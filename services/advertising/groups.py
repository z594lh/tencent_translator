"""广告组查询与竞价设置。"""
from services.permissions.shop_scope import current as shop_scope
from core.database import get_db_connection
from services.shops.clients import get_ads_api_client
from services.advertising.metrics import _get_shop_id_optional, _parse_pagination, _parse_date_range, _map_entity_row
from services.advertising.operations import _log_operation


def list_ad_groups(query_args):
    campaign_id = query_args.get("campaign_id", "").strip()
    if not campaign_id:
        return ({"status": "error", "message": "缺少 campaign_id"}), 400
    start_date, end_date = _parse_date_range(query_args)
    shop_id = _get_shop_id_optional(query_args)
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
                    "sales_7d", "purchases_7d", "name", "state", "serving_status", "default_bid"}
    if sort_by not in allowed_sort:
        sort_by = "cost"
    sort_dir = "DESC" if sort_dir.lower() == "desc" else "ASC"

    conn = get_db_connection()
    try:
        # 报表条件放 ON 子句
        report_on = ["r.report_type = 'spAdvertisedProduct'",
                     "r.report_date BETWEEN %s AND %s"]
        params = [start_date, end_date]
        if shop_id:
            report_on.append("r.shop_id = %s"); params.append(shop_id)

        # 实体条件放 WHERE 子句
        entity_where = [f"e.campaign_id = %s"]
        params.append(campaign_id)
        if shop_id:
            entity_where.append("e.campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns WHERE shop_id = %s)")
            params.append(shop_id)
        if search:
            entity_where.append("e.name LIKE %s"); params.append(f"%{search}%")
        if state:
            if state == "unarchived":
                entity_where.append("e.state != %s"); params.append("archived")
            else:
                entity_where.append("e.state = %s"); params.append(state)

        report_on.append(shop_scope().condition('r.shop_id'))
        entity_where.append("e.campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns WHERE " + shop_scope().condition('shop_id') + ")")
        on_sql = " AND ".join(report_on)
        where_sql = "WHERE " + " AND ".join(entity_where)

        entity_fields = [
            "MIN(e.ad_group_id) AS ad_group_id",
            "MIN(e.name) AS name",
            "MIN(e.state) AS state",
            "MIN(e.default_bid) AS default_bid",
            "MIN(e.serving_status) AS serving_status",
            "MIN(e.campaign_id) AS campaign_id",
        ]

        base_from = f"""FROM amazon_ads_ad_groups e
                 LEFT JOIN amazon_ads_raw_reports r ON r.ad_group_id = e.ad_group_id AND {on_sql}
                 {where_sql}"""
        base_group = "GROUP BY e.ad_group_id"

        with conn.cursor() as c:
            if having_sql:
                count_sql = f"SELECT COUNT(*) AS total FROM (SELECT 1 {base_from} {base_group} {having_sql}) t"
                c.execute(count_sql, params + having_params)
            else:
                count_sql = f"SELECT COUNT(DISTINCT e.ad_group_id) AS total FROM amazon_ads_ad_groups e LEFT JOIN amazon_ads_raw_reports r ON r.ad_group_id = e.ad_group_id AND {on_sql} {where_sql}"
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
                       "cpc", "ctr", "cvr", "cpa", "acos", "default_bid"):
                v = item.get(k)
                if v is not None:
                    try:
                        item[k] = float(v) if "." in str(v) or k in ("cpc", "ctr", "cvr", "cpa", "acos", "default_bid") else int(float(v))
                    except (ValueError, TypeError):
                        pass
        return ({"status": "success", "data": {"list": list_data, "total": total}})
    finally:
        conn.close()


def ad_group_detail(ad_group_id):
    """广告组详情"""
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("SELECT * FROM amazon_ads_ad_groups WHERE ad_group_id = %s AND campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns WHERE " + shop_scope().condition("shop_id") + ")", (ad_group_id,))
            row = c.fetchone()
        if not row:
            return ({"status": "error", "message": "广告组不存在"}), 404
        return ({"status": "success", "data": _map_entity_row(row)})
    finally:
        conn.close()


def update_ad_group(json_body, ad_group_id):
    body = json_body or {}
    shop_id = body.get("shop_id")
    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400

    try:
        client = get_ads_api_client(int(shop_id))
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 400

    updates = {}
    for key in ("state", "defaultBid"):
        if key in body:
            v = body[key]
            if key == "defaultBid":
                try:
                    v = float(v)
                except (ValueError, TypeError):
                    return ({"status": "error", "message": "defaultBid 必须是数字"}), 400
            updates[key] = v
    if not updates:
        return ({"status": "error", "message": "无更新字段"}), 400

    api_updates = dict(updates)
    db_state = updates.get("state")
    if db_state and str(db_state).lower() == "archived":
        api_updates["state"] = "PAUSED"

    try:
        client.update_ad_group(ad_group_id, api_updates)
    except Exception as e:
        _log_operation(shop_id, 0, "ad_group", ad_group_id,
                       f"更新失败: {updates}", status=0, error_message=str(e))
        return ({"status": "error", "message": str(e)}), 500

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            set_parts, vals = [], []
            if "state" in updates:
                set_parts.append("state = %s"); vals.append(updates["state"])
            if "defaultBid" in updates:
                set_parts.append("default_bid = %s"); vals.append(float(updates["defaultBid"]))
            if set_parts:
                vals.append(ad_group_id)
                c.execute(f"UPDATE amazon_ads_ad_groups SET {', '.join(set_parts)} WHERE ad_group_id = %s", vals)
        conn.commit()
    finally:
        conn.close()

    _log_operation(shop_id, 0, "ad_group", ad_group_id, f"更新成功: {updates}")
    return ({"status": "success", "message": "更新成功"})
