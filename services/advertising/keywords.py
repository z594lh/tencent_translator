"""关键词查询、竞价和导入。"""
from services.permissions.shop_scope import current as shop_scope
import io
import csv
import openpyxl
from core.database import get_db_connection
from services.shops.clients import get_ads_api_client
from services.advertising.sync.repository import _sync_created_keywords
from services.advertising.metrics import _get_shop_id_optional, _parse_pagination, _parse_date_range, _map_entity_row
from services.advertising.operations import _log_operation


def list_keywords(query_args):
    start_date, end_date = _parse_date_range(query_args)
    shop_id = _get_shop_id_optional(query_args)
    campaign_id = query_args.get("campaign_id", "").strip() or None
    ad_group_id = query_args.get("ad_group_id", "").strip() or None
    search = query_args.get("search", "").strip()
    state = query_args.get("state", "").strip()
    sort_by = query_args.get("sort_by", "cost").strip()
    sort_dir = query_args.get("sort_dir", "desc").strip()
    page, page_size = _parse_pagination(query_args)

    _RANGE_OPS = [("_gt", ">"), ("_gte", ">="), ("_lt", "<"), ("_lte", "<=")]
    _RAW_FIELDS = {
        "impressions":  "SUM(r.impressions)",
        "clicks":       "SUM(r.clicks)",
        "cost":         "SUM(r.cost)",
        "purchases_7d": "SUM(r.purchases_7d)",
        "sales_7d":     "SUM(r.sales_7d)",
    }
    _COMPUTED_FIELDS = {
        "ctr":  "COALESCE(SUM(r.clicks),0) / NULLIF(COALESCE(SUM(r.impressions),0), 0) * 100",
        "cpc":  "COALESCE(SUM(r.cost),0) / NULLIF(COALESCE(SUM(r.clicks),0), 0)",
        "cvr":  "COALESCE(SUM(r.purchases_7d),0) / NULLIF(COALESCE(SUM(r.clicks),0), 0) * 100",
        "cpa":  "COALESCE(SUM(r.cost),0) / NULLIF(COALESCE(SUM(r.purchases_7d),0), 0)",
        "acos": "COALESCE(SUM(r.cost),0) / NULLIF(COALESCE(SUM(r.sales_7d),0), 0) * 100",
        "roas": "COALESCE(SUM(r.sales_7d),0) / NULLIF(COALESCE(SUM(r.cost),0), 0)",
    }
    _ALL_METRICS = {**_RAW_FIELDS, **_COMPUTED_FIELDS}

    having_clauses = []
    for field, expr in _ALL_METRICS.items():
        for suffix, op in _RANGE_OPS:
            val = query_args.get(f"{field}{suffix}", "").strip()
            if val:
                try: float(val)
                except ValueError: continue
                having_clauses.append(f"({expr}) {op} %s")
    having_sql = (" HAVING " + " AND ".join(having_clauses)) if having_clauses else ""
    having_params = []
    for field in _ALL_METRICS:
        for suffix, _op in _RANGE_OPS:
            val = query_args.get(f"{field}{suffix}", "").strip()
            if val:
                try: having_params.append(float(val))
                except ValueError: pass

    allowed_sort = {"cost", "impressions", "clicks", "cpc", "ctr", "cvr", "cpa", "acos",
                    "sales_7d", "purchases_7d", "keyword_text", "match_type", "state", "serving_status", "bid"}
    if sort_by not in allowed_sort:
        sort_by = "cost"
    sort_dir = "DESC" if sort_dir.lower() == "desc" else "ASC"

    conn = get_db_connection()
    try:
        # 报表条件放 ON 子句
        report_on = ["r.report_type = 'spTargeting'",
                     "r.report_date BETWEEN %s AND %s"]
        params = [start_date, end_date]
        if shop_id:
            report_on.append("r.shop_id = %s"); params.append(shop_id)

        # 实体条件放 WHERE 子句
        entity_where = []
        if shop_id:
            entity_where.append("e.campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns WHERE shop_id = %s)")
            params.append(shop_id)
        if campaign_id:
            entity_where.append("e.campaign_id = %s"); params.append(campaign_id)
        if ad_group_id:
            entity_where.append("e.ad_group_id = %s"); params.append(ad_group_id)
        if search:
            entity_where.append("(e.keyword_text LIKE %s OR CAST(e.keyword_id AS CHAR) = %s)")
            params.extend([f"%{search}%", search])
        if state:
            if state == "unarchived":
                entity_where.append("e.state != %s"); params.append("archived")
            else:
                entity_where.append("e.state = %s"); params.append(state)

        report_on.append(shop_scope().condition('r.shop_id'))
        entity_where.append("e.campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns WHERE " + shop_scope().condition('shop_id') + ")")
        on_sql = " AND ".join(report_on)
        where_sql = ("WHERE " + " AND ".join(entity_where)) if entity_where else ""

        entity_fields = [
            "MIN(e.keyword_id) AS keyword_id",
            "MIN(e.keyword_text) AS keyword_text",
            "MIN(e.match_type) AS match_type",
            "MIN(e.state) AS state",
            "MIN(e.bid) AS bid",
            "MIN(e.serving_status) AS serving_status",
            "MIN(e.campaign_id) AS campaign_id",
            "MIN(e.ad_group_id) AS ad_group_id",
        ]

        base_from = f"""FROM amazon_ads_keywords e
                 LEFT JOIN amazon_ads_raw_reports r ON r.keyword_id = e.keyword_id AND {on_sql}
                 {where_sql}"""
        base_group = "GROUP BY e.keyword_id"

        with conn.cursor() as c:
            if having_sql:
                count_sql = f"SELECT COUNT(*) AS total FROM (SELECT 1 {base_from} {base_group} {having_sql}) t"
                c.execute(count_sql, params + having_params)
            else:
                count_sql = f"SELECT COUNT(DISTINCT e.keyword_id) AS total FROM amazon_ads_keywords e LEFT JOIN amazon_ads_raw_reports r ON r.keyword_id = e.keyword_id AND {on_sql} {where_sql}"
                c.execute(count_sql, params)
            total = c.fetchone()["total"]

            c.execute(f"""
                SELECT {', '.join(entity_fields)},
                    COALESCE(SUM(r.impressions), 0) AS impressions,
                    COALESCE(SUM(r.clicks), 0) AS clicks,
                    COALESCE(SUM(r.cost), 0) AS cost,
                    COALESCE(SUM(r.purchases_7d), 0) AS purchases_7d,
                    COALESCE(SUM(r.sales_7d), 0) AS sales_7d,
                    COALESCE(MAX(r.top_of_search_impression_share), 0) AS top_of_search_impression_share
                {base_from}
                {base_group}
                {having_sql}
                ORDER BY {sort_by} {sort_dir}
                LIMIT %s OFFSET %s
            """, params + having_params + [page_size, (page - 1) * page_size])
            rows = c.fetchall()

        list_data = [_map_entity_row(dict(r)) for r in rows]
        for item in list_data:
            for k in ("impressions", "clicks", "cost", "purchases_7d", "sales_7d",
                       "cpc", "ctr", "cvr", "cpa", "acos", "bid"):
                v = item.get(k)
                if v is not None:
                    try:
                        item[k] = float(v) if "." in str(v) or k in ("cpc", "ctr", "cvr", "cpa", "acos", "bid") else int(float(v))
                    except (ValueError, TypeError):
                        pass
        return ({"status": "success", "data": {"list": list_data, "total": total}})
    finally:
        conn.close()


def update_keyword(json_body, keyword_id):
    body = json_body or {}
    shop_id = body.get("shop_id")
    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400

    updates = {k: v for k, v in body.items() if k in ("state", "bid")}
    if updates.get("bid") is not None:
        updates["bid"] = float(updates["bid"])
    if not updates:
        return ({"status": "error", "message": "无更新字段"}), 400

    db_state = updates.get("state")
    api_updates = dict(updates)
    if db_state and str(db_state).lower() == "archived":
        api_updates["state"] = "PAUSED"

    try:
        client = get_ads_api_client(int(shop_id))
        client.update_keyword(keyword_id, api_updates)
    except Exception as e:
        _log_operation(shop_id, 0, "keyword", keyword_id,
                       f"更新失败: {updates}", status=0, error_message=str(e))
        return ({"status": "error", "message": str(e)}), 500

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            set_parts, vals = [], []
            if "state" in updates:
                set_parts.append("state = %s"); vals.append(updates["state"] if db_state else updates["state"])
            if "bid" in updates:
                set_parts.append("bid = %s"); vals.append(float(updates["bid"]))
            if set_parts:
                vals.append(keyword_id)
                c.execute(f"UPDATE amazon_ads_keywords SET {', '.join(set_parts)} WHERE keyword_id = %s", vals)
        conn.commit()
    finally:
        conn.close()

    _log_operation(shop_id, 0, "keyword", keyword_id, f"更新成功: {updates}")
    return ({"status": "success", "message": "更新成功"})


def keyword_bid_recommendations(json_body):
    body = json_body or {}
    shop_id = body.get("shop_id")
    campaign_id = body.get("campaign_id")
    ad_group_id = body.get("ad_group_id")
    keywords = body.get("keywords", [])
    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400
    if not campaign_id or not ad_group_id:
        return ({"status": "error", "message": "缺少 campaign_id 或 ad_group_id"}), 400
    try:
        client = get_ads_api_client(int(shop_id))
        payload = {
            "campaignId": campaign_id,
            "adGroupId": ad_group_id,
            "recommendationType": "TARGETING_EXPRESSION",
            "targetingExpressions": [
                {
                    "expressionType": "KEYWORD",
                    "keywordText": kw.get("keywordText"),
                    "matchType": kw.get("matchType"),
                }
                for kw in keywords
            ],
        }
        resp = client._request(
            "POST", "/sp/targets/bid/recommendations",
            json_data=payload,
        )
        recommendations = resp.get("bidRecommendations", [])
        result = []
        for rec in recommendations:
            expr = rec.get("targetingExpression") or {}
            item = {
                "keywordText": expr.get("keywordText"),
                "matchType": expr.get("matchType"),
                "suggestedBid": rec.get("suggestedBid"),
                "suggestedBidRange": {
                    "low": rec.get("rangeStart"),
                    "high": rec.get("rangeEnd"),
                },
            }
            result.append(item)
        return ({"status": "success", "data": result})
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def create_keywords(json_body):
    body = json_body or {}
    shop_id = body.get("shop_id")
    campaign_id = body.get("campaign_id")
    ad_group_id = body.get("ad_group_id")
    keywords = body.get("keywords", [])
    if not shop_id or not keywords:
        return ({"status": "error", "message": "缺少 shop_id 或 keywords"}), 400

    transformed = []
    null_bid_texts = []
    for kw in keywords:
        item = {
            "campaignId": campaign_id,
            "adGroupId": ad_group_id,
            "keywordText": kw.get("keywordText"),
            "matchType": kw.get("matchType"),
            "state": kw.get("state", "enabled"),
        }
        bid = kw.get("bid")
        if bid is not None:
            item["bid"] = float(bid)
        else:
            null_bid_texts.append(kw.get("keywordText", ""))
        transformed.append(item)

    if null_bid_texts:
        return ({
            "status": "error",
            "message": f"以下关键词缺少 bid: {', '.join(null_bid_texts)}。请先调用 /keywords/bid-recommendations 获取建议竞价",
        }), 400

    try:
        client = get_ads_api_client(int(shop_id))
        resp = client.create_keywords(transformed)
        _sync_created_keywords(resp, int(shop_id), transformed)
        return ({"status": "success", "data": resp})
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def upload_keywords(form_data, uploads):
    shop_id = form_data.get("shop_id")
    campaign_id = form_data.get("campaign_id")
    ad_group_id = form_data.get("ad_group_id")
    if not shop_id or not campaign_id or not ad_group_id:
        return ({"status": "error", "message": "缺少 shop_id / campaign_id / ad_group_id"}), 400

    file = uploads.get("file")
    if not file:
        return ({"status": "error", "message": "缺少上传文件"}), 400

    filename = (file.filename or "").lower()
    try:
        if filename.endswith(".csv"):
            content = file.read().decode("utf-8-sig")
            reader = csv.reader(io.StringIO(content))
            rows = [row for row in reader]
        else:
            wb = openpyxl.load_workbook(io.BytesIO(file.read()), data_only=True)
            ws = wb.active
            rows = [[str(c.value or "").strip() for c in row] for row in ws.iter_rows()]

        if not rows or len(rows) < 2:
            return ({"status": "error", "message": "文件无数据"}), 400

        headers = [h.strip().lower() for h in rows[0]]
        kw_col = next((i for i, h in enumerate(headers) if h in ("keywordtext", "keyword", "关键词")), 0)
        mt_col = next((i for i, h in enumerate(headers) if h in ("matchtype", "match_type", "匹配类型")), 1)
        bid_col = next((i for i, h in enumerate(headers) if h in ("bid", "竞价")), 2)

        VALID_MATCH_TYPES = {"BROAD", "PHRASE", "EXACT"}
        keywords = []
        errors = []
        for idx, row in enumerate(rows[1:], start=2):
            kw_text = (row[kw_col] if kw_col < len(row) else "").strip()
            mt_raw = (row[mt_col] if mt_col < len(row) else "").strip()
            bid_raw = (row[bid_col] if bid_col < len(row) else "").strip()
            mt = mt_raw.upper()

            if not kw_text:
                continue
            if mt not in VALID_MATCH_TYPES:
                errors.append(f"第{idx}行: matchType 无效 ({mt_raw})，应为 BROAD/PHRASE/EXACT")
                continue

            item = {"keywordText": kw_text, "matchType": mt}
            if bid_raw:
                try:
                    item["bid"] = float(bid_raw)
                except ValueError:
                    errors.append(f"第{idx}行: bid 格式错误 ({bid_raw})")
                    continue
            keywords.append(item)

        if errors:
            return ({"status": "error", "message": "; ".join(errors)}), 400
        if not keywords:
            return ({"status": "error", "message": "未解析到有效的关键词数据"}), 400

        transformed = []
        null_bid_texts = []
        for kw in keywords:
            item = {
                "campaignId": int(campaign_id),
                "adGroupId": int(ad_group_id),
                "keywordText": kw["keywordText"],
                "matchType": kw["matchType"],
                "state": "enabled",
            }
            if "bid" in kw:
                item["bid"] = kw["bid"]
            else:
                null_bid_texts.append(kw["keywordText"])
            transformed.append(item)

        if null_bid_texts:
            return ({
                "status": "error",
                "message": f"以下关键词缺少 bid，请在文件中填写: {', '.join(null_bid_texts)}",
            }), 400

        try:
            client = get_ads_api_client(int(shop_id))
            resp = client.create_keywords(transformed)
            _sync_created_keywords(resp, int(shop_id), transformed)
            return ({"status": "success", "data": resp})
        except Exception as e:
            return ({"status": "error", "message": str(e)}), 500
    except Exception as e:
        return ({"status": "error", "message": f"文件解析失败: {str(e)}"}), 400
