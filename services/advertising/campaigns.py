"""广告账户、活动列表及活动设置。"""
from services.permissions.shop_scope import current as shop_scope
import json
from core.database import get_db_connection
from services.shops.clients import get_ads_api_client
from services.advertising.metrics import _get_shop_id_optional, _parse_pagination, _parse_date_range, _map_entity_row
from services.advertising.operations import _log_operation
from services.advertising.placements import _PLACEMENT_FIX


def list_accounts():
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute(f"""
                SELECT s.id AS shop_id, s.shop_name, s.marketplace_id, s.region,
                       cg.group_name
                FROM amazon_shops s
                LEFT JOIN amazon_credential_groups cg ON s.credential_group_id = cg.id
                WHERE {shop_scope().condition('s.id')} AND s.status = 1 AND s.ads_refresh_token IS NOT NULL AND s.ads_refresh_token != ''
                ORDER BY cg.group_name, s.shop_name
            """)
            shops = c.fetchall()
        groups = {}
        for s in shops:
            gn = s["group_name"] or "默认"
            if gn not in groups:
                groups[gn] = []
            groups[gn].append({
                "shop_id": s["shop_id"],
                "shop_name": s["shop_name"],
                "marketplace_id": s["marketplace_id"],
                "region": s["region"],
            })
        return ({"status": "success", "data": groups})
    finally:
        conn.close()


def list_campaigns(query_args):
    start_date, end_date = _parse_date_range(query_args)
    shop_id = _get_shop_id_optional(query_args)
    search = query_args.get("search", "").strip()
    state = query_args.get("state", "").strip()
    serving_status = query_args.get("serving_status", "").strip()
    targeting_type = query_args.get("targeting_type", "").strip()
    sort_by = query_args.get("sort_by", "cost").strip()
    sort_dir = query_args.get("sort_dir", "desc").strip()
    page, page_size = _parse_pagination(query_args)

    # 区间筛选
    _RANGE_OPS = [("_gt", ">"), ("_gte", ">="), ("_lt", "<"), ("_lte", "<=")]
    _RAW_FIELDS = {
        "impressions":   "SUM(r.impressions)",
        "clicks":        "SUM(r.clicks)",
        "cost":          "SUM(r.cost)",
        "purchases_7d":  "SUM(r.purchases_7d)",
        "sales_7d":      "SUM(r.sales_7d)",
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
                try:
                    float(val)
                except ValueError:
                    continue
                having_clauses.append(f"({expr}) {op} %s")
    having_sql = (" HAVING " + " AND ".join(having_clauses)) if having_clauses else ""

    having_params = []
    for field in _ALL_METRICS:
        for suffix, _op in _RANGE_OPS:
            val = query_args.get(f"{field}{suffix}", "").strip()
            if val:
                try:
                    having_params.append(float(val))
                except ValueError:
                    pass

    # 排序白名单
    allowed_sort = {"cost", "impressions", "clicks", "cpc", "ctr", "cvr", "cpa", "acos",
                    "sales_7d", "purchases_7d", "name", "state", "serving_status", "daily_budget"}
    if sort_by not in allowed_sort:
        sort_by = "cost"
    sort_dir = "DESC" if sort_dir.lower() == "desc" else "ASC"

    conn = get_db_connection()
    try:
        # 报表条件放 ON 子句（LEFT JOIN 时不会过滤掉无报表数据的实体）
        report_on = ["r.report_type = 'spCampaigns'",
                     "r.report_date BETWEEN %s AND %s"]
        params = [start_date, end_date]

        if shop_id:
            report_on.append("r.shop_id = %s"); params.append(shop_id)

        # 实体条件放 WHERE 子句
        entity_where = []
        if shop_id:
            entity_where.append("e.shop_id = %s"); params.append(shop_id)
        if search:
            entity_where.append("(e.name LIKE %s OR CAST(e.campaign_id AS CHAR) = %s)")
            params.extend([f"%{search}%", search])
        if state:
            if state == "unarchived":
                entity_where.append("e.state != %s"); params.append("archived")
            else:
                entity_where.append("e.state = %s"); params.append(state)
        if serving_status:
            entity_where.append("e.serving_status = %s"); params.append(serving_status)
        if targeting_type:
            entity_where.append("e.targeting_type = %s"); params.append(targeting_type)

        report_on.append(shop_scope().condition('r.shop_id'))
        entity_where.append(shop_scope().condition('e.shop_id'))
        on_sql = " AND ".join(report_on)
        where_sql = ("WHERE " + " AND ".join(entity_where)) if entity_where else ""

        entity_fields = [
            "MIN(e.campaign_id) AS campaign_id",
            "MIN(e.name) AS name",
            "MIN(e.state) AS state",
            "MIN(e.targeting_type) AS targeting_type",
            "MIN(e.serving_status) AS serving_status",
            "MIN(e.daily_budget) AS daily_budget",
            "MIN(e.start_date) AS start_date",
            "MIN(e.end_date) AS end_date",
            "MIN(e.bidding) AS bidding",
            "MIN(e.last_update_datetime) AS last_update_datetime",
            "MIN(e.synced_at) AS synced_at",
            "MIN(e.re_open_day) AS re_open_day",
        ]

        base_from = f"""FROM amazon_ads_campaigns e
                 LEFT JOIN amazon_ads_raw_reports r ON r.campaign_id = e.campaign_id AND {on_sql}
                 {where_sql}"""
        base_group = "GROUP BY e.campaign_id"

        with conn.cursor() as c:
            # 总数
            if having_sql:
                count_sql = f"""
                    SELECT COUNT(*) AS total FROM (
                        SELECT 1
                        {base_from}
                        {base_group}
                        {having_sql}
                    ) t
                """
                c.execute(count_sql, params + having_params)
            else:
                count_sql = f"""
                    SELECT COUNT(DISTINCT e.campaign_id) AS total
                    FROM amazon_ads_campaigns e
                    LEFT JOIN amazon_ads_raw_reports r ON r.campaign_id = e.campaign_id AND {on_sql}
                    {where_sql}
                """
                c.execute(count_sql, params)
            total = c.fetchone()["total"]

            c.execute(f"""
                SELECT
                    {', '.join(entity_fields)},
                    {', '.join(f"{expr} AS {name}" for name, expr in _COMPUTED_FIELDS.items())},
                    COALESCE(SUM(r.impressions), 0) AS impressions,
                    COALESCE(SUM(r.clicks), 0) AS clicks,
                    COALESCE(SUM(r.cost), 0) AS cost,
                    COALESCE(SUM(r.purchases_7d), 0) AS purchases_7d,
                    COALESCE(SUM(r.purchases_14d), 0) AS purchases_14d,
                    COALESCE(SUM(r.purchases_30d), 0) AS purchases_30d,
                    COALESCE(SUM(r.sales_7d), 0) AS sales_7d,
                    COALESCE(MAX(r.top_of_search_impression_share), 0) AS top_of_search_impression_share,
                    COALESCE(SUM(r.sales_14d), 0) AS sales_14d,
                    COALESCE(SUM(r.sales_30d), 0) AS sales_30d,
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
                       "purchases_14d", "sales_14d", "purchases_30d", "sales_30d",
                       "cpc", "ctr", "cvr", "cpa", "acos", "daily_budget"):
                v = item.get(k)
                if v is not None:
                    try:
                        item[k] = float(v) if "." in str(v) or k in ("cpc", "ctr", "cvr", "cpa", "acos", "daily_budget") else int(float(v))
                    except (ValueError, TypeError):
                        pass
        return ({"status": "success", "data": {"list": list_data, "total": total}})
    finally:
        conn.close()


def campaign_detail(campaign_id):
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("SELECT * FROM amazon_ads_campaigns WHERE campaign_id = %s AND " + shop_scope().condition("shop_id"), (campaign_id,))
            row = c.fetchone()
        if not row:
            return ({"status": "error", "message": "活动不存在"}), 404
        d = _map_entity_row(row)
        print(f"[CPC] GET /campaigns/{campaign_id} → daily_budget={d.get('daily_budget')}, state={d.get('state')}, strategy={d.get('bidding_strategy')}")
        return ({"status": "success", "data": d})
    finally:
        conn.close()


def update_campaign(json_body, campaign_id):
    body = json_body or {}
    print(f"[CPC] PUT /campaigns/{campaign_id} body keys={list(body.keys())} dailyBudget={body.get('dailyBudget')!r} state={body.get('state')!r} bidding_keys={list(body.get('bidding',{}).keys())}")
    shop_id = body.get("shop_id")
    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400

    try:
        client = get_ads_api_client(int(shop_id))
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 400

    updates = {}
    for key in ("state", "dailyBudget", "startDate", "endDate"):
        if key in body:
            v = body[key]
            if key == "state":
                print(f"[CPC] update_campaign {campaign_id} state={v!r}")
            if key == "dailyBudget" and v is not None:
                try:
                    v = float(v)
                except (ValueError, TypeError):
                    return ({"status": "error", "message": "dailyBudget 必须是数字"}), 400
            updates[key] = v
    if "bidding" in body:
        bidding = body["bidding"]
        # 纠正常见错误枚举值
        for pb in bidding.get("placementBidding", []):
            wrong = pb.get("placement", "")
            if wrong in _PLACEMENT_FIX:
                pb["placement"] = _PLACEMENT_FIX[wrong]
        strategy = bidding.get("strategy", "")
        if strategy == "FIXED":
            bidding["strategy"] = "MANUAL"
        updates["bidding"] = bidding

    if not updates:
        return ({"status": "error", "message": "无更新字段"}), 400

    # v3 API PUT 不支持 ARCHIVED，软归档：对 Amazon 发 PAUSED，本地存 archived
    api_updates = dict(updates)
    db_state = updates.get("state")
    if db_state and str(db_state).lower() == "archived":
        api_updates["state"] = "PAUSED"

    try:
        client.update_campaign(campaign_id, api_updates)
    except Exception as e:
        _log_operation(shop_id, campaign_id, "campaign", campaign_id,
                       f"更新失败: {updates}", status=0, error_message=str(e))
        return ({"status": "error", "message": str(e)}), 500

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            set_parts, vals = [], []
            if "state" in updates:
                set_parts.append("state = %s"); vals.append(updates["state"] if db_state else updates["state"])
            if "dailyBudget" in updates:
                set_parts.append("daily_budget = %s"); vals.append(float(updates["dailyBudget"]))
            if "startDate" in updates:
                set_parts.append("start_date = %s"); vals.append(updates["startDate"])
            if "endDate" in updates:
                set_parts.append("end_date = %s"); vals.append(updates["endDate"])
            if "bidding" in updates:
                set_parts.append("bidding = %s"); vals.append(json.dumps(updates["bidding"]))
            if set_parts:
                vals.append(campaign_id)
                c.execute(f"UPDATE amazon_ads_campaigns SET {', '.join(set_parts)} WHERE campaign_id = %s", vals)
        conn.commit()
    finally:
        conn.close()

    _log_operation(shop_id, campaign_id, "campaign", campaign_id, f"更新成功: {updates}")
    return ({"status": "success", "message": "更新成功"})
