"""广告商品及投放状态。"""
from services.permissions.shop_scope import current as shop_scope
from core.database import get_db_connection
from services.shops.clients import get_ads_api_client
from services.advertising.metrics import _get_shop_id_optional, _parse_pagination, _parse_date_range, _compute_metrics
from services.advertising.operations import _log_operation


def list_product_ads(query_args):
    campaign_id = query_args.get("campaign_id", "").strip()
    ad_group_id = query_args.get("ad_group_id", "").strip()
    start_date, end_date = _parse_date_range(query_args)
    shop_id = _get_shop_id_optional(query_args)
    search = query_args.get("search", "").strip()
    state = query_args.get("state", "").strip()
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

    conn = get_db_connection()
    try:
        # 报表条件放 ON 子句
        report_on = ["r.report_type = 'spAdvertisedProduct'",
                     "r.report_date BETWEEN %s AND %s"]
        params = [start_date, end_date]
        join_where = f"e.campaign_id = r.campaign_id AND e.asin = r.advertised_asin AND {' AND '.join(report_on)}"

        if shop_id:
            join_where += " AND r.shop_id = %s"; params.append(shop_id)

        # 实体条件放 WHERE 子句
        join_where += " AND " + shop_scope().condition("r.shop_id")
        entity_where = ["e.campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns WHERE " + shop_scope().condition("shop_id") + ")"]
        if shop_id:
            entity_where.append("e.campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns WHERE shop_id = %s)")
            params.append(shop_id)
        if campaign_id:
            entity_where.append("e.campaign_id = %s"); params.append(campaign_id)
        if ad_group_id:
            entity_where.append("e.ad_group_id = %s"); params.append(ad_group_id)
        if search:
            entity_where.append("(e.asin LIKE %s OR e.sku LIKE %s)")
            params.extend([f"%{search}%", f"%{search}%"])
        if state:
            if state == "unarchived":
                entity_where.append("e.state != %s"); params.append("archived")
            else:
                entity_where.append("e.state = %s"); params.append(state)

        where_sql = ("WHERE " + " AND ".join(entity_where)) if entity_where else ""

        base_from = f"""FROM amazon_ads_product_ads e
                 LEFT JOIN amazon_ads_raw_reports r ON {join_where}
                 LEFT JOIN amazon_listings l ON l.shop_id=(SELECT shop_id FROM amazon_ads_campaigns WHERE campaign_id=e.campaign_id) AND l.asin = e.asin COLLATE utf8mb4_unicode_ci
                 {where_sql}"""
        base_group = "GROUP BY e.ad_id"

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
                    SELECT COUNT(DISTINCT e.ad_id) AS total
                    {base_from}
                """
                c.execute(count_sql, params)
            total = c.fetchone()["total"]

            # 分页数据
            c.execute(f"""
                SELECT
                    e.ad_id,
                    MIN(e.asin) AS asin,
                    MIN(e.sku) AS sku,
                    MIN(e.state) AS state,
                    MIN(e.serving_status) AS serving_status,
                    MIN(e.campaign_id) AS campaign_id,
                    MIN(e.ad_group_id) AS ad_group_id,
                    MIN(l.main_image_url) AS main_image_url,
                    MIN(l.item_name) AS item_name,
                    COALESCE(SUM(r.impressions), 0) AS impressions,
                    COALESCE(SUM(r.clicks), 0) AS clicks,
                    COALESCE(SUM(r.cost), 0) AS cost,
                    COALESCE(SUM(r.purchases_7d), 0) AS purchases_7d,
                    COALESCE(SUM(r.sales_7d), 0) AS sales_7d,
                    COALESCE(MAX(r.top_of_search_impression_share), 0) AS top_of_search_impression_share
                {base_from}
                {base_group}
                {having_sql}
                ORDER BY cost DESC
                LIMIT %s OFFSET %s
            """, params + having_params + [page_size, (page - 1) * page_size])
            rows = c.fetchall()

        list_data = [_compute_metrics(dict(r)) for r in rows]
        for item in list_data:
            for k in ("impressions", "clicks", "cost", "purchases_7d", "sales_7d",
                       "cpc", "ctr", "cvr", "cpa", "acos"):
                v = item.get(k)
                if v is not None:
                    try:
                        item[k] = float(v) if "." in str(v) or k in ("cpc", "ctr", "cvr", "cpa", "acos") else int(float(v))
                    except (ValueError, TypeError):
                        pass
        return ({"status": "success", "data": {"list": list_data, "total": total}})
    finally:
        conn.close()


def update_product_ad(json_body, ad_id):
    body = json_body or {}
    shop_id = body.get("shop_id")
    state = body.get("state")
    if not shop_id or not state:
        return ({"status": "error", "message": "缺少 shop_id 或 state"}), 400
    api_state = state.upper() if state else state
    if api_state == "ARCHIVED":
        api_state = "PAUSED"
    try:
        client = get_ads_api_client(int(shop_id))
        client.update_product_ad(ad_id, {"state": api_state})
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("UPDATE amazon_ads_product_ads SET state = %s WHERE ad_id = %s", (state, ad_id))
        conn.commit()
    finally:
        conn.close()

    _log_operation(shop_id, 0, "product_ad", ad_id, f"状态 -> {state}")
    return ({"status": "success", "message": "更新成功"})
