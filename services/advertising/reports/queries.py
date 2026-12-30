"""搜索词、日报和实体关系查询。"""
from services.permissions.shop_scope import current as shop_scope
from core.database import get_db_connection
from services.translation.keywords import enrich_rows as enrich_search_translations
from services.advertising.metrics import _get_shop_id_optional, _parse_pagination, _parse_date_range, _compute_metrics, _map_entity_row


def list_search_terms(query_args):
    campaign_id = query_args.get("campaign_id", "").strip()
    ad_group_id = query_args.get("ad_group_id", "").strip()
    start_date, end_date = _parse_date_range(query_args)
    shop_id = _get_shop_id_optional(query_args)
    search = query_args.get("search", "").strip()
    targeting_type_label = query_args.get("targeting_type_label", "").strip()
    keyword_match_type = query_args.get("keyword_match_type", "").strip()
    page, page_size = _parse_pagination(query_args)

    # 区间筛选：支持 _gt / _gte / _lt / _lte 后缀
    _RANGE_OPS = [
        ("_gt", ">"),
        ("_gte", ">="),
        ("_lt", "<"),
        ("_lte", "<="),
    ]
    # 原始字段 → HAVING 表达式（聚合后名称即为别名）
    _RAW_FIELDS = {
        "impressions":   "SUM(impressions)",
        "clicks":        "SUM(clicks)",
        "cost":          "SUM(cost)",
        "purchases_7d":  "SUM(purchases_7d)",
        "sales_7d":      "SUM(sales_7d)",
    }
    # 计算字段 → HAVING 表达式
    _COMPUTED_FIELDS = {
        "ctr":  "COALESCE(SUM(clicks),0) / NULLIF(COALESCE(SUM(impressions),0), 0) * 100",
        "cpc":  "COALESCE(SUM(cost),0) / NULLIF(COALESCE(SUM(clicks),0), 0)",
        "cvr":  "COALESCE(SUM(purchases_7d),0) / NULLIF(COALESCE(SUM(clicks),0), 0) * 100",
        "cpa":  "COALESCE(SUM(cost),0) / NULLIF(COALESCE(SUM(purchases_7d),0), 0)",
        "acos": "COALESCE(SUM(cost),0) / NULLIF(COALESCE(SUM(sales_7d),0), 0) * 100",
        "roas": "COALESCE(SUM(sales_7d),0) / NULLIF(COALESCE(SUM(cost),0), 0)",
    }
    _ALL_METRICS = {**_RAW_FIELDS, **_COMPUTED_FIELDS}

    # 排序：sort_by / sort_dir 可选，字段无效时回退默认（cost desc）
    sort_by = query_args.get("sort_by", "").strip()
    sort_dir = query_args.get("sort_dir", "desc").strip()
    if sort_by not in _ALL_METRICS:
        sort_by = "cost"
    sort_dir = "DESC" if sort_dir.lower() == "desc" else "ASC"
    sort_expr = _ALL_METRICS[sort_by]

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

    conn = get_db_connection()
    try:
        where = ["report_type = 'spSearchTerm'", "report_date BETWEEN %s AND %s"]
        params = [start_date, end_date]
        where.append(shop_scope().condition('shop_id'))
        if shop_id:
            where.append("shop_id = %s"); params.append(shop_id)
        if campaign_id:
            where.append("campaign_id = %s"); params.append(campaign_id)
        if ad_group_id:
            where.append("ad_group_id = %s"); params.append(ad_group_id)
        if search:
            where.append("customer_search_term LIKE %s"); params.append(f"%{search}%")
        if keyword_match_type:
            where.append("keyword_match_type = %s"); params.append(keyword_match_type)

        _EXPR_TO_KEYWORD = {
            "紧密匹配": "close-match",
            "宽泛匹配": "loose-match",
            "同类商品": "substitutes",
            "关联商品": "complements",
        }
        if targeting_type_label:
            kw = _EXPR_TO_KEYWORD.get(targeting_type_label, targeting_type_label)
            where.append("keyword_text = %s"); params.append(kw)

        where_sql = "WHERE " + " AND ".join(where)

        # 提取区间筛选参数值（按顺序与 having_clauses 对应）
        having_params = []
        for field in _ALL_METRICS:
            for suffix, _op in _RANGE_OPS:
                val = query_args.get(f"{field}{suffix}", "").strip()
                if val:
                    try:
                        having_params.append(float(val))
                    except ValueError:
                        pass

        base_from = f"FROM amazon_ads_raw_reports {where_sql}"
        base_group = "GROUP BY customer_search_term, campaign_id"

        with conn.cursor() as c:
            # 总数：有 HAVING 时用子查询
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
                    SELECT COUNT(DISTINCT CONCAT(customer_search_term, '|', campaign_id)) AS total
                    {base_from}
                """
                c.execute(count_sql, params)
            total = c.fetchone()["total"]

            # 分页数据
            c.execute(f"""
                SELECT
                    customer_search_term,
                    MIN(keyword_text) AS keyword_text,
                    MIN(keyword_match_type) AS keyword_match_type,
                    MIN(campaign_id) AS campaign_id,
                    MIN(campaign_name) AS campaign_name,
                    MIN(ad_group_id) AS ad_group_id,
                    MIN(ad_group_name) AS ad_group_name,
                    CASE MIN(keyword_text)
                        WHEN 'close-match' THEN '紧密匹配'
                        WHEN 'loose-match' THEN '宽泛匹配'
                        WHEN 'substitutes' THEN '同类商品'
                        WHEN 'complements' THEN '关联商品'
                        ELSE ''
                    END AS targeting_type_label,
                    COALESCE(SUM(impressions), 0) AS impressions,
                    COALESCE(SUM(clicks), 0) AS clicks,
                    COALESCE(SUM(cost), 0) AS cost,
                    COALESCE(SUM(purchases_7d), 0) AS purchases_7d,
                    COALESCE(SUM(sales_7d), 0) AS sales_7d,
                    COALESCE(MAX(top_of_search_impression_share), 0) AS top_of_search_impression_share
                {base_from}
                {base_group}
                {having_sql}
                ORDER BY {sort_expr} {sort_dir}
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
        with conn.cursor() as translation_cursor:
            enrich_search_translations(list_data,field='customer_search_term',cursor=translation_cursor)
        return ({"status": "success", "data": {"list": list_data, "total": total}})
    finally:
        conn.close()


def latest_report_date(query_args):
    """获取最新报告日期（实际已有数据的最新日期，来自 amazon_ads_raw_reports）"""
    shop_id = _get_shop_id_optional(query_args)
    report_type = query_args.get("report_type", "").strip()

    allowed_types = {"spCampaigns", "spAdvertisedProduct", "spTargeting",
                     "spSearchTerm", "spCampaignsPlacement"}
    if report_type and report_type not in allowed_types:
        return ({"status": "error", "message": f"无效的 report_type: {report_type}"}), 400

    conn = get_db_connection()
    try:
        where = []
        params = []
        where.append(shop_scope().condition('shop_id'))
        if shop_id:
            where.append("shop_id = %s"); params.append(shop_id)
        if report_type:
            where.append("report_type = %s"); params.append(report_type)
        where_sql = ("WHERE " + " AND ".join(where)) if where else ""

        with conn.cursor() as c:
            c.execute(f"SELECT MAX(report_date) AS latest_date FROM amazon_ads_raw_reports {where_sql}", params)
            row = c.fetchone()

        latest_date = row["latest_date"] if row else None
        if latest_date is not None:
            latest_date = str(latest_date)
        return ({"status": "success", "data": {"latest_date": latest_date}})
    finally:
        conn.close()


def get_daily_data(query_args):
    entity_type = query_args.get("type", "").strip()
    entity_id = query_args.get("id", "").strip()
    start_date, end_date = _parse_date_range(query_args)
    shop_id = _get_shop_id_optional(query_args)

    conn = get_db_connection()
    try:
        # ========== 1. 广告花费数据（原有逻辑） ==========
        report_rows = []
        if entity_type and entity_id:
            # targeting 特殊处理
            if entity_type == "target":
                with conn.cursor() as c:
                    c.execute(
                        "SELECT resolved_expression, campaign_id, ad_group_id FROM amazon_ads_targets WHERE target_id = %s AND campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns WHERE " + shop_scope().condition("shop_id") + ")",
                        (entity_id,)
                    )
                    target = c.fetchone()
                if not target:
                    return ({"status": "error", "message": f"target {entity_id} 不存在"}), 404
                _REPORT_EXPR_MAP = {
                    "QUERY_HIGH_REL_MATCHES": "close-match",
                    "QUERY_BROAD_REL_MATCHES": "loose-match",
                    "ASIN_ACCESSORY_RELATED": "complements",
                    "ASIN_SUBSTITUTE_RELATED": "substitutes",
                }
                report_expr = _REPORT_EXPR_MAP.get(target["resolved_expression"], target["resolved_expression"])
                where = [
                    "report_type = %s", "report_date BETWEEN %s AND %s",
                    "targeting_expression = %s", "campaign_id = %s", "ad_group_id = %s",
                ]
                params = ["spTargeting", start_date, end_date, report_expr,
                          str(target["campaign_id"]), str(target["ad_group_id"])]
            else:
                type_config = {
                    "campaign": ("spCampaigns", "campaign_id"),
                    "adgroup": ("spAdvertisedProduct", "ad_group_id"),
                    "keyword": ("spTargeting", "keyword_id"),
                    "searchterm": ("spSearchTerm", "customer_search_term"),
                    "placement": ("spCampaignsPlacement", "placement"),
                }
                cfg = type_config.get(entity_type)
                if not cfg:
                    return ({"status": "error", "message": f"不支持的类型: {entity_type}"}), 400
                report_type, id_col = cfg
                where = ["report_type = %s", "report_date BETWEEN %s AND %s", f"{id_col} = %s"]
                params = [report_type, start_date, end_date, entity_id]
        else:
            # 全量聚合：所有 campaign 的 spCampaigns 数据
            where = ["report_type = 'spCampaigns'", "report_date BETWEEN %s AND %s"]
            params = [start_date, end_date]

        where.append(shop_scope().condition('shop_id'))
        if shop_id:
            where.append("shop_id = %s"); params.append(shop_id)
        where_sql = "WHERE " + " AND ".join(where)

        with conn.cursor() as c:
            c.execute(f"""
                SELECT
                    report_date,
                    COALESCE(SUM(impressions), 0) AS impressions,
                    COALESCE(SUM(clicks), 0) AS clicks,
                    COALESCE(SUM(cost), 0) AS cost,
                    COALESCE(SUM(purchases_7d), 0) AS purchases_7d,
                    COALESCE(SUM(sales_7d), 0) AS sales_7d,
                    COALESCE(MAX(top_of_search_impression_share), 0) AS top_of_search_impression_share
                FROM amazon_ads_raw_reports
                {where_sql}
                GROUP BY report_date
                ORDER BY report_date ASC
            """, params)
            report_rows = c.fetchall()

        list_data = [_compute_metrics(dict(r)) for r in report_rows]
        return ({"status": "success", "data": {"list": list_data}})
    finally:
        conn.close()


def structure_tree(query_args):
    shop_id = _get_shop_id_optional(query_args)

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            where = "WHERE " + shop_scope().condition("shop_id")
            params = []
            if shop_id:
                where += " AND shop_id = %s"
                params.append(shop_id)

            c.execute(f"SELECT * FROM amazon_ads_campaigns {where} ORDER BY name", params)
            campaigns = c.fetchall()

            tree = []
            for camp in campaigns:
                cid = camp["campaign_id"]
                camp_data = _map_entity_row(camp)
                node = {
                    "id": f"campaign_{cid}",
                    "label": camp["name"] or f"Campaign #{cid}",
                    "type": "campaign",
                    "data": camp_data,
                    "children": [],
                }

                c.execute("SELECT * FROM amazon_ads_ad_groups WHERE campaign_id = %s", (cid,))
                for ag in c.fetchall():
                    ag_id = ag["ad_group_id"]
                    ag_node = {
                        "id": f"adgroup_{ag_id}",
                        "label": ag["name"] or f"AdGroup #{ag_id}",
                        "type": "ad_group",
                        "data": dict(ag),
                        "children": [],
                    }

                    c.execute("SELECT keyword_id, keyword_text, match_type, state FROM amazon_ads_keywords WHERE ad_group_id = %s LIMIT 20", (ag_id,))
                    for kw in c.fetchall():
                        ag_node["children"].append({
                            "id": f"keyword_{kw['keyword_id']}",
                            "label": kw["keyword_text"],
                            "type": "keyword",
                            "data": dict(kw),
                        })

                    c.execute("SELECT target_id, resolved_expression, state FROM amazon_ads_targets WHERE ad_group_id = %s LIMIT 20", (ag_id,))
                    for tgt in c.fetchall():
                        ag_node["children"].append({
                            "id": f"target_{tgt['target_id']}",
                            "label": tgt["resolved_expression"],
                            "type": "target",
                            "data": dict(tgt),
                        })

                    c.execute("SELECT ad_id, asin, sku FROM amazon_ads_product_ads WHERE ad_group_id = %s LIMIT 20", (ag_id,))
                    for pa in c.fetchall():
                        ag_node["children"].append({
                            "id": f"productad_{pa['ad_id']}",
                            "label": pa["asin"] or pa["sku"],
                            "type": "product_ad",
                            "data": dict(pa),
                        })

                    node["children"].append(ag_node)
                tree.append(node)

        return ({"status": "success", "data": tree})
    finally:
        conn.close()
