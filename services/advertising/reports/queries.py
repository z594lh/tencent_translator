"""搜索词、日报和实体关系查询。"""
from services.permissions.shop_scope import current as shop_scope
from services.advertising.queries import TARGET_ID, REPORT_SCOPE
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

    having_clauses, having_params = [], []
    for field, expr in _ALL_METRICS.items():
        for suffix, op in _RANGE_OPS:
            val = query_args.get(f"{field}{suffix}", "").strip()
            if val:
                try:
                    value = float(val)
                    if not -1e15 <= value <= 1e15:
                        raise ValueError()
                except ValueError:
                    return {"status": "error", "message": "筛选数值无效"}, 400
                having_params.append(value)
                having_clauses.append(f"({expr}) {op} %s")

    having_sql = (" HAVING " + " AND ".join(having_clauses)) if having_clauses else ""

    conn = get_db_connection()
    try:
        where = ["report_type = 'spSearchTerm'", "report_date BETWEEN %s AND %s"]
        params = [start_date, end_date]
        where.extend([shop_scope().condition('shop_id'), REPORT_SCOPE])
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

        base_from = f"FROM amazon_ads_raw_reports r {where_sql}"
        base_group = "GROUP BY customer_search_term, campaign_id"

        with conn.cursor() as c:
            c.execute(f"SELECT COUNT(*) AS total FROM (SELECT 1 {base_from} {base_group} {having_sql}) t",
                      params + having_params)
            total = c.fetchone()["total"]
            page = min(page, max(1, (total + page_size - 1) // page_size))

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
                ORDER BY {sort_expr} {sort_dir}, customer_search_term, campaign_id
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
        return ({"status": "success", "data": {"list": list_data, "total": total, "page": page}})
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
        where.extend([shop_scope().condition('shop_id'), REPORT_SCOPE])
        if shop_id:
            where.append("shop_id = %s"); params.append(shop_id)
        if report_type:
            where.append("report_type = %s"); params.append(report_type)
        where_sql = ("WHERE " + " AND ".join(where)) if where else ""

        with conn.cursor() as c:
            c.execute(f"SELECT MAX(report_date) AS latest_date FROM amazon_ads_raw_reports r {where_sql}", params)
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
            if entity_type == "target":
                where = ["report_type='spTargeting'", "report_date BETWEEN %s AND %s", TARGET_ID + "=%s",
                         "EXISTS (SELECT 1 FROM amazon_ads_targets t WHERE t.target_id=%s "
                         "AND t.campaign_id=r.campaign_id AND t.ad_group_id=r.ad_group_id)"]
                params = [start_date, end_date, entity_id, entity_id]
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

        where.extend([shop_scope().condition('shop_id'), REPORT_SCOPE])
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
                FROM amazon_ads_raw_reports r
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
    """按已授权活动批量查询，保留每组每类最多 20 条的预览。"""
    shop_id = _get_shop_id_optional(query_args)
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            scope = shop_scope().condition('a.shop_id')
            active = f"""FROM amazon_ads_campaigns a JOIN amazon_shops s
                ON s.id=a.shop_id AND s.status=1 AND s.ads_profile_id=a.profile_id
                WHERE a.shop_id=%s AND {scope}"""
            c.execute(f'SELECT a.* {active} ORDER BY a.name,a.campaign_id', (shop_id,))
            tree = {row['campaign_id']: {
                'id': f"campaign_{row['campaign_id']}", 'label': row['name'] or f"Campaign #{row['campaign_id']}",
                'type': 'campaign', 'data': _map_entity_row(row), 'children': []
            } for row in c.fetchall()}
            if not tree:
                return {'status': 'success', 'data': []}
            c.execute(f"""SELECT g.* FROM amazon_ads_ad_groups g
                JOIN (SELECT a.campaign_id {active}) allowed ON allowed.campaign_id=g.campaign_id
                ORDER BY g.campaign_id,g.ad_group_id""", (shop_id,))
            groups = {}
            for row in c.fetchall():
                cid, gid = row['campaign_id'], row['ad_group_id']
                group = {'id': f'adgroup_{gid}', 'label': row['name'] or f'AdGroup #{gid}',
                         'type': 'ad_group', 'data': row, 'children': []}
                groups[cid, gid] = group
                tree[cid]['children'].append(group)
            _load_children(c, groups)
            return {'status': 'success', 'data': list(tree.values())}
    finally:
        conn.close()


def _load_children(cursor, groups):
    # MySQL 5.7 不支持窗口函数。每组先限制数量，分批读取，避免把所有关键词加载到内存。
    preview = (
        ('keywords', 'keyword', 'keyword', 'keyword_id', 'keyword_text', 'match_type,state'),
        ('targets', 'target', 'target', 'target_id', 'resolved_expression', 'state'),
        ('product_ads', 'productad', 'product_ad', 'ad_id', 'asin', 'sku'),
    )
    pairs = list(groups)
    for table, prefix, kind, key, label, extra in preview:
        select = f"""(SELECT campaign_id,ad_group_id,{key},{label},{extra}
            FROM amazon_ads_{table} WHERE campaign_id=%s AND ad_group_id=%s ORDER BY {key} LIMIT 20)"""
        for start in range(0, len(pairs), 64):
            batch = pairs[start:start + 64]
            cursor.execute(' UNION ALL '.join([select] * len(batch)), [v for pair in batch for v in pair])
            for row in cursor.fetchall():
                parent = groups[row.pop('campaign_id'), row.pop('ad_group_id')]
                parent['children'].append({'id': f'{prefix}_{row[key]}', 'type': kind,
                                           'label': row[label] or row.get('sku'), 'data': row})
