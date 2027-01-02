"""广告汇总、日趋势与活动层次查询。"""
from services.permissions.shop_scope import current as shop_scope
from core.database import get_db_connection
from services.advertising.reports.daily import generate_advertising_daily
from core.validation import DomainError
from services.business_reports import periods
from services.business_reports.filters import _to_json_serializable, _parse_pagination, _get_shop_id_optional


def list_advertising_reports(query_args):
    """
    分页查询广告效果报表
    周报/月报实时从日报数据聚合，不再预生成。
    """
    try:
        report_type = query_args.get('type', '').strip() or 'daily'
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)
        page, page_size = _parse_pagination(query_args)

        conn = get_db_connection()
        try:
            if report_type in ('weekly', 'monthly'):
                if report_type == 'weekly':
                    group_expr = "YEARWEEK(report_date, 1)"
                    label_expr = "CONCAT(MIN(report_date), '~', MAX(report_date)) AS report_week"
                    order_by = "ORDER BY MIN(report_date) DESC"
                else:
                    group_expr = "DATE_FORMAT(report_date, '%%Y-%%m')"
                    label_expr = "DATE_FORMAT(MIN(report_date), '%%Y-%%m') AS report_month"
                    order_by = "ORDER BY MIN(report_date) DESC"

                where_clauses = ["report_type = 'daily'", "dimension_type = 'overall'", "shop_id IN %s"]
                params = [_aggregate_stores(conn, query_args)]
                if start_date:
                    where_clauses.append("report_date >= %s"); params.append(start_date)
                if end_date:
                    where_clauses.append("report_date <= %s"); params.append(end_date)
                where_sql = "WHERE " + " AND ".join(where_clauses)

                with conn.cursor() as cursor:
                    cursor.execute(f"SELECT COUNT(DISTINCT {group_expr}) AS total FROM report_advertising {where_sql}", params)
                    total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                with conn.cursor() as cursor:
                    cursor.execute(f"""
                        SELECT
                            {label_expr},
                            SUM(impressions) AS impressions,
                            SUM(clicks) AS clicks,
                            SUM(ad_spend) AS ad_spend,
                            SUM(orders_7d) AS orders_7d,
                            SUM(sales_7d) AS sales_7d,
                            CASE WHEN SUM(clicks) > 0 THEN SUM(ad_spend) / SUM(clicks) ELSE 0 END AS cpc,
                            CASE WHEN SUM(impressions) > 0 THEN SUM(clicks) / SUM(impressions) * 100 ELSE 0 END AS ctr,
                            CASE WHEN SUM(sales_7d) > 0 THEN SUM(ad_spend) / SUM(sales_7d) * 100 ELSE 0 END AS acos,
                            CASE WHEN SUM(ad_spend) > 0 THEN SUM(sales_7d) / SUM(ad_spend) ELSE 0 END AS roas
                        FROM report_advertising
                        {where_sql}
                        GROUP BY {group_expr}
                        {order_by}
                        LIMIT %s OFFSET %s
                    """, params + [page_size, offset])
                    rows = cursor.fetchall()

                return ({
                    "status": "success",
                    "data": {
                        "list": _to_json_serializable(rows),
                        "total": total,
                        "page": page,
                        "page_size": page_size,
                    }
                })
            else:
                # daily: 直接查表
                where_clauses = []
                params = []
                if report_type:
                    where_clauses.append("report_type = %s"); params.append(report_type)
                where_clauses.append(shop_scope().condition('shop_id'))
                if shop_id is not None:
                    where_clauses.append("shop_id = %s"); params.append(shop_id)
                if start_date:
                    where_clauses.append("report_date >= %s"); params.append(start_date)
                if end_date:
                    where_clauses.append("report_date <= %s"); params.append(end_date)
                where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

                with conn.cursor() as cursor:
                    cursor.execute(f"SELECT COUNT(*) AS total FROM report_advertising {where_sql}", params)
                    total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                with conn.cursor() as cursor:
                    cursor.execute(f"""
                        SELECT * FROM report_advertising
                        {where_sql}
                        ORDER BY report_date DESC, dimension_type, ad_spend DESC
                        LIMIT %s OFFSET %s
                    """, params + [page_size, offset])
                    rows = cursor.fetchall()

                return ({
                    "status": "success",
                    "data": {
                        "list": _to_json_serializable(rows),
                        "total": total,
                        "page": page,
                        "page_size": page_size,
                    }
                })
        finally:
            conn.close()
    except DomainError:
        raise
    except Exception:
        return {"status": "error", "message": "广告报表读取失败"}, 500


def _aggregate_stores(conn, args):
    # 旧接口没有币种切换提示，跨币种时必须明确指定，避免混算或静默少算。
    with conn.cursor() as cur:
        stores, meta = periods.scope(cur, args, ads=True, selected=periods.shop_ids(args))
    if not args.get('currency') and len(meta['currencies']) > 1:
        raise DomainError('所选店铺使用不同币种，请指定币种或单个店铺')
    return tuple(stores) or (None,)


def _metric_source(conn, args):
    """汇总与趋势只读一个广告维度，并同时约束上级编号和授权店铺。"""
    where = ["r.report_type='daily'", "r.shop_id IN %s"]
    params = [_aggregate_stores(conn, args)]
    for key, expression in (('start_date','r.report_date >= %s'), ('end_date','r.report_date <= %s')):
        value = args.get(key, '').strip()
        if value:
            where.append(expression)
            params.append(value)
    dimension = 'overall'
    for key, field, level in (('campaign_id','campaign_id','campaign'),
                              ('ad_group_id','ad_group_id','ad_group'),
                              ('advertised_asin','asin','asin')):
        value = args.get(key, '').strip()
        if value:
            dimension = level
            where.append(f'r.{field} = %s')
            params.append(value)
    # 历史无上级的商品可能与同日完整明细重叠，仅供单独核对。
    if dimension == 'asin':
        where.extend(["r.campaign_id <> ''", "r.ad_group_id <> ''"])
    where.append("r.dimension_type = %s")
    params.append(dimension)
    return "WHERE " + " AND ".join(where), params


def advertising_summary(query_args):
    try:
        conn = get_db_connection()
        try:
            where_sql, params = _metric_source(conn, query_args)

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT
                        COUNT(*) AS record_count,
                        SUM(impressions) AS total_impressions,
                        SUM(clicks) AS total_clicks,
                        SUM(ad_spend) AS total_ad_spend,
                        SUM(orders_7d) AS total_orders_7d,
                        SUM(sales_7d) AS total_sales_7d,
                        CASE WHEN SUM(sales_7d) > 0 THEN SUM(ad_spend) / SUM(sales_7d) * 100 ELSE 0 END AS avg_acos_7d,
                        CASE WHEN SUM(ad_spend) > 0 THEN SUM(sales_7d) / SUM(ad_spend) ELSE 0 END AS avg_roas_7d,
                        CASE WHEN SUM(clicks) > 0 THEN SUM(ad_spend) / SUM(clicks) ELSE 0 END AS avg_cpc,
                        CASE WHEN SUM(impressions) > 0 THEN SUM(clicks) / SUM(impressions) * 100 ELSE 0 END AS avg_ctr
                    FROM report_advertising r
                    {where_sql}
                """, params)
                summary = cursor.fetchone()

            return ({"status": "success", "data": _to_json_serializable(summary)})
        finally:
            conn.close()
    except DomainError:
        raise
    except Exception:
        return {"status": "error", "message": "广告报表读取失败"}, 500


def advertising_trend(query_args):
    try:
        report_type = query_args.get('type', '').strip() or 'daily'
        conn = get_db_connection()
        try:
            where_sql, params = _metric_source(conn, query_args)

            if report_type == 'weekly':
                time_col = "CONCAT(MIN(report_date), '~', MAX(report_date)) AS time_label"
                group_expr = "YEARWEEK(report_date, 1)"
                order_sql = "ORDER BY MIN(report_date)"
            elif report_type == 'monthly':
                time_col = "DATE_FORMAT(MIN(report_date), '%%Y-%%m') AS time_label"
                group_expr = "DATE_FORMAT(report_date, '%%Y-%%m')"
                order_sql = "ORDER BY MIN(report_date)"
            else:
                time_col = "report_date AS time_label"
                group_expr = "report_date"
                order_sql = "ORDER BY report_date"

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT {time_col},
                        SUM(impressions) AS impressions,
                        SUM(clicks) AS clicks,
                        SUM(ad_spend) AS ad_spend,
                        SUM(orders_7d) AS orders_7d,
                        SUM(sales_7d) AS sales_7d,
                        CASE WHEN SUM(clicks) > 0 THEN SUM(ad_spend) / SUM(clicks) ELSE 0 END AS cpc,
                        CASE WHEN SUM(impressions) > 0 THEN SUM(clicks) / SUM(impressions) * 100 ELSE 0 END AS ctr,
                        CASE WHEN SUM(sales_7d) > 0 THEN SUM(ad_spend) / SUM(sales_7d) * 100 ELSE 0 END AS acos,
                        CASE WHEN SUM(ad_spend) > 0 THEN SUM(sales_7d) / SUM(ad_spend) ELSE 0 END AS roas
                    FROM report_advertising r
                    {where_sql}
                    GROUP BY {group_expr}
                    {order_sql}
                """, params)
                rows = cursor.fetchall()

            return ({"status": "success", "data": _to_json_serializable(rows)})
        finally:
            conn.close()
    except DomainError:
        raise
    except Exception:
        return {"status": "error", "message": "广告报表读取失败"}, 500


def advertising_daily_tree(query_args):
    """一次性返回当前页完整四层树形数据（日报/周报/月报统一入口）：
    日期(周/月) → 活动 → 广告组 → 商品
    """
    try:
        report_type = query_args.get('type', '').strip() or 'daily'
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        page, page_size = _parse_pagination(query_args)

        # 周/月聚合参数
        if report_type == 'weekly':
            group_expr = "YEARWEEK(report_date, 1)"
            label_expr = "CONCAT(MIN(report_date), '~', MAX(report_date)) AS report_date"
            order_by = "ORDER BY MIN(report_date) DESC"
            count_expr = "COUNT(DISTINCT YEARWEEK(report_date, 1))"
        elif report_type == 'monthly':
            group_expr = "DATE_FORMAT(report_date, '%%Y-%%m')"
            label_expr = "CONCAT(DATE_FORMAT(MIN(report_date), '%%Y-%%m'), '') AS report_date"
            order_by = "ORDER BY MIN(report_date) DESC"
            count_expr = "COUNT(DISTINCT DATE_FORMAT(report_date, '%%Y-%%m'))"
        else:
            group_expr = "report_date"
            label_expr = "report_date"
            order_by = "ORDER BY report_date DESC"
            count_expr = "COUNT(DISTINCT report_date)"

        conn = get_db_connection()
        try:
            # 1. 第一层（分页）
            ids = _aggregate_stores(conn, query_args)
            where = ["report_type = 'daily'", "dimension_type = 'overall'", "shop_id IN %s"]
            params = [ids]
            if start_date:
                where.append("report_date >= %s"); params.append(start_date)
            if end_date:
                where.append("report_date <= %s"); params.append(end_date)
            where_sql = "WHERE " + " AND ".join(where)

            with conn.cursor() as c:
                c.execute(f"SELECT {count_expr} AS total FROM report_advertising {where_sql}", params)
                total = c.fetchone()['total']

            offset = (page - 1) * page_size
            with conn.cursor() as c:
                c.execute(f"""
                    SELECT {label_expr},
                           {f'{group_expr} AS _group,' if report_type != 'daily' else ''}
                           SUM(impressions) impressions, SUM(clicks) clicks, SUM(ad_spend) ad_spend,
                           CASE WHEN SUM(clicks)>0 THEN SUM(ad_spend)/SUM(clicks) ELSE 0 END cpc,
                           CASE WHEN SUM(impressions)>0 THEN SUM(clicks)/SUM(impressions)*100 ELSE 0 END ctr,
                           SUM(orders_7d) orders_7d, SUM(sales_7d) sales_7d,
                           CASE WHEN SUM(sales_7d)>0 THEN SUM(ad_spend)/SUM(sales_7d)*100 ELSE 0 END acos_7d,
                           CASE WHEN SUM(ad_spend)>0 THEN SUM(sales_7d)/SUM(ad_spend) ELSE 0 END roas_7d,
                           SUM(orders_30d) orders_30d, SUM(sales_30d) sales_30d,
                           CASE WHEN SUM(sales_30d)>0 THEN SUM(ad_spend)/SUM(sales_30d)*100 ELSE 0 END acos_30d,
                           CASE WHEN SUM(ad_spend)>0 THEN SUM(sales_30d)/SUM(ad_spend) ELSE 0 END roas_30d
                    FROM report_advertising
                    {where_sql}
                    GROUP BY {group_expr}
                    {order_by}
                    LIMIT %s OFFSET %s
                """, params + [page_size, offset])
                dates = c.fetchall()

            if not dates:
                return ({"status":"success","data":{"list":[],"total":0,"page":page,"page_size":page_size}})

            # 只取本页周期。不同店铺的同编号活动、广告组必须分开挂接。
            keys = tuple(row.get('_group', row['report_date']) for row in dates)
            def _query_dimension(dimension_type, fields_extra, group_cols):
                w = ["report_type='daily'", "dimension_type=%s", "shop_id IN %s", f"{group_expr} IN %s"]
                p2 = [dimension_type, ids, keys]
                if start_date:
                    w.append("report_date >= %s"); p2.append(start_date)
                if end_date:
                    w.append("report_date <= %s"); p2.append(end_date)
                ws = " AND ".join(w)
                return f"""
                    SELECT {group_expr} AS _group, shop_id, {fields_extra},
                           SUM(impressions) impressions, SUM(clicks) clicks, SUM(ad_spend) ad_spend,
                           CASE WHEN SUM(clicks)>0 THEN SUM(ad_spend)/SUM(clicks) ELSE 0 END cpc,
                           CASE WHEN SUM(impressions)>0 THEN SUM(clicks)/SUM(impressions)*100 ELSE 0 END ctr,
                           SUM(orders_7d) orders_7d, SUM(sales_7d) sales_7d,
                           CASE WHEN SUM(sales_7d)>0 THEN SUM(ad_spend)/SUM(sales_7d)*100 ELSE 0 END acos_7d,
                           CASE WHEN SUM(ad_spend)>0 THEN SUM(sales_7d)/SUM(ad_spend) ELSE 0 END roas_7d,
                           SUM(orders_30d) orders_30d, SUM(sales_30d) sales_30d,
                           CASE WHEN SUM(sales_30d)>0 THEN SUM(ad_spend)/SUM(sales_30d)*100 ELSE 0 END acos_30d,
                           CASE WHEN SUM(ad_spend)>0 THEN SUM(sales_30d)/SUM(ad_spend) ELSE 0 END roas_30d
                    FROM report_advertising
                    WHERE {ws}
                    GROUP BY _group, shop_id, {group_cols}
                """, p2

            # 2. 活动层
            sql_c, pc = _query_dimension('campaign', 'campaign_id, MAX(campaign_name) campaign_name', 'campaign_id')
            campaign_map = {}
            with conn.cursor() as c:
                c.execute(sql_c, pc)
                for r in c.fetchall():
                    grp = str(r.pop('_group'))
                    campaign_map.setdefault(grp, []).append(r)

            # 3. 广告组层
            sql_a, pa = _query_dimension('ad_group', 'campaign_id, ad_group_id, MAX(ad_group_name) ad_group_name', 'campaign_id, ad_group_id')
            ag_map = {}
            with conn.cursor() as c:
                c.execute(sql_a, pa)
                for r in c.fetchall():
                    grp = str(r.pop('_group'))
                    cid = r.pop('campaign_id')
                    ag_map.setdefault((grp, r['shop_id'], cid), []).append(r)

            # 4. 商品层
            prod_map = {}
            with conn.cursor() as c:
                c.execute(f"""
                    SELECT {group_expr} AS _group, r.shop_id, r.campaign_id, r.ad_group_id,
                           r.asin advertised_asin, MAX(r.sku) advertised_sku,
                           COALESCE(MAX(p.product_name), '') product_name,
                           SUM(r.impressions) impressions, SUM(r.clicks) clicks, SUM(r.ad_spend) ad_spend,
                           CASE WHEN SUM(r.clicks)>0 THEN SUM(r.ad_spend)/SUM(r.clicks) ELSE 0 END cpc,
                           CASE WHEN SUM(r.impressions)>0 THEN SUM(r.clicks)/SUM(r.impressions)*100 ELSE 0 END ctr,
                           SUM(r.orders_7d) orders_7d, SUM(r.sales_7d) sales_7d,
                           CASE WHEN SUM(r.sales_7d)>0 THEN SUM(r.ad_spend)/SUM(r.sales_7d)*100 ELSE 0 END acos_7d,
                           CASE WHEN SUM(r.ad_spend)>0 THEN SUM(r.sales_7d)/SUM(r.ad_spend) ELSE 0 END roas_7d,
                           SUM(r.orders_30d) orders_30d, SUM(r.sales_30d) sales_30d,
                           CASE WHEN SUM(r.sales_30d)>0 THEN SUM(r.ad_spend)/SUM(r.sales_30d)*100 ELSE 0 END acos_30d,
                           CASE WHEN SUM(r.ad_spend)>0 THEN SUM(r.sales_30d)/SUM(r.ad_spend) ELSE 0 END roas_30d
                    FROM report_advertising r
                    LEFT JOIN product_sales p ON p.shop_id=r.shop_id AND p.seller_sku=r.sku COLLATE utf8mb4_bin AND BINARY p.seller_sku=BINARY r.sku AND BINARY p.asin=BINARY r.asin AND p.status = 1
                    WHERE r.report_type='daily' AND r.dimension_type='asin'
                      AND r.asin != ''
                      AND r.shop_id IN %s AND {group_expr} IN %s
                      {f"AND r.report_date>=%s" if start_date else ""}
                      {f"AND r.report_date<=%s" if end_date else ""}
                    GROUP BY _group, r.shop_id, r.campaign_id, r.ad_group_id, r.asin
                    ORDER BY ad_spend DESC
                """, (ids, keys, *params[1:]))
                for r in c.fetchall():
                    grp = str(r.pop('_group'))
                    cid = r.pop('campaign_id')
                    agid = r.pop('ad_group_id')
                    prod_map.setdefault((grp, r['shop_id'], cid, agid), []).append(r)

            # 5. 组装树
            tree = []
            for date_row in dates:
                d = str(date_row.pop('_group', date_row['report_date']))
                date_node = dict(date_row)
                date_node['children'] = []
                for camp in campaign_map.get(d, []):
                    cid = camp['campaign_id']
                    camp_node = dict(camp)
                    camp_node['children'] = []
                    for ag in ag_map.get((d, camp['shop_id'], cid), []):
                        agid = ag['ad_group_id']
                        ag_node = dict(ag)
                        ag_node['children'] = prod_map.get((d, camp['shop_id'], cid, agid), [])
                        camp_node['children'].append(ag_node)
                    date_node['children'].append(camp_node)
                tree.append(date_node)

            return ({
                "status": "success",
                "data": {"list": tree, "total": total, "page": page, "page_size": page_size}
            })
        finally:
            conn.close()
    except DomainError:
        raise
    except Exception:
        return {"status": "error", "message": "广告报表读取失败"}, 500


def advertising_daily(query_args):
    """第一层：日期汇总列表（分页）"""
    try:
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)
        page, page_size = _parse_pagination(query_args)

        conn = get_db_connection()
        try:
            where_clauses = ["report_type = 'daily'", "dimension_type = 'overall'"]
            params = []
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s"); params.append(shop_id)
            if start_date:
                where_clauses.append("report_date >= %s"); params.append(start_date)
            if end_date:
                where_clauses.append("report_date <= %s"); params.append(end_date)
            where_sql = "WHERE " + " AND ".join(where_clauses)

            with conn.cursor() as cursor:
                cursor.execute(f"SELECT COUNT(*) AS total FROM report_advertising {where_sql}", params)
                total = cursor.fetchone()['total']

            offset = (page - 1) * page_size
            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT shop_id, report_date, impressions, clicks, ad_spend,
                           ctr, cpc, orders_7d, sales_7d, acos_7d, roas_7d,
                           orders_30d, sales_30d, acos_30d, roas_30d
                    FROM report_advertising
                    {where_sql}
                    ORDER BY report_date DESC, shop_id
                    LIMIT %s OFFSET %s
                """, params + [page_size, offset])
                rows = cursor.fetchall()

            return ({
                "status": "success",
                "data": {"list": _to_json_serializable(rows), "total": total, "page": page, "page_size": page_size}
            })
        finally:
            conn.close()
    except Exception as e:
        print(f"[advertising_daily] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def advertising_daily_campaigns(query_args, date):
    """第二层：指定日期下的广告活动列表"""
    try:
        shop_id = _get_shop_id_optional(query_args)

        conn = get_db_connection()
        try:
            where_clauses = ["report_type = 'daily'", "dimension_type = 'campaign'", "report_date = %s"]
            params = [date]
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s"); params.append(shop_id)
            where_sql = "WHERE " + " AND ".join(where_clauses)

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT shop_id, campaign_id, campaign_name,
                           impressions, clicks, ad_spend, ctr, cpc,
                           orders_7d, sales_7d, acos_7d, roas_7d,
                           orders_30d, sales_30d, acos_30d, roas_30d
                    FROM report_advertising
                    {where_sql}
                    ORDER BY ad_spend DESC
                """, params)
                rows = cursor.fetchall()

            return ({"status": "success", "data": _to_json_serializable(rows)})
        finally:
            conn.close()
    except Exception as e:
        print(f"[advertising_daily_campaigns] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def advertising_daily_ad_groups(query_args, date, campaign_id):
    """第三层：指定日期 + 广告活动下的广告组列表"""
    try:
        shop_id = _get_shop_id_optional(query_args)

        conn = get_db_connection()
        try:
            where_clauses = ["report_type = 'daily'", "dimension_type = 'ad_group'", "report_date = %s", "campaign_id = %s"]
            params = [date, campaign_id]
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s"); params.append(shop_id)
            where_sql = "WHERE " + " AND ".join(where_clauses)

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT shop_id, ad_group_id, ad_group_name,
                           impressions, clicks, ad_spend, ctr, cpc,
                           orders_7d, sales_7d, acos_7d, roas_7d,
                           orders_30d, sales_30d, acos_30d, roas_30d
                    FROM report_advertising
                    {where_sql}
                    ORDER BY ad_spend DESC
                """, params)
                rows = cursor.fetchall()

            return ({"status": "success", "data": _to_json_serializable(rows)})
        finally:
            conn.close()
    except Exception as e:
        print(f"[advertising_daily_ad_groups] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def advertising_daily_products(query_args, date, campaign_id, ad_group_id):
    """第四层：指定日期 + 广告活动 + 广告组下的广告商品列表"""
    try:
        shop_id = _get_shop_id_optional(query_args)

        conn = get_db_connection()
        try:
            where_clauses = ["report_type = 'daily'", "dimension_type = 'asin'", "report_date = %s", "campaign_id = %s", "ad_group_id = %s"]
            params = [date, campaign_id, ad_group_id]
            where_clauses.append(shop_scope().condition('r.shop_id'))
            if shop_id is not None:
                where_clauses.append("r.shop_id = %s"); params.append(shop_id)
            where_sql = "WHERE " + " AND ".join(where_clauses)

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT r.shop_id, r.ad_group_id, r.ad_group_name, r.asin AS advertised_asin, r.sku AS advertised_sku,
                           COALESCE(p.product_name, '') AS product_name,
                           r.impressions, r.clicks, r.ad_spend, r.ctr, r.cpc,
                           r.orders_7d, r.sales_7d, r.acos_7d, r.roas_7d,
                           r.orders_30d, r.sales_30d, r.acos_30d, r.roas_30d
                    FROM report_advertising r
                    LEFT JOIN product_sales p ON p.shop_id=r.shop_id AND p.seller_sku=r.sku COLLATE utf8mb4_bin AND BINARY p.seller_sku=BINARY r.sku AND BINARY p.asin=BINARY r.asin AND p.status = 1
                    {where_sql}
                    ORDER BY r.ad_spend DESC
                """, params)
                rows = cursor.fetchall()

            return ({"status": "success", "data": _to_json_serializable(rows)})
        finally:
            conn.close()
    except Exception as e:
        print(f"[advertising_daily_products] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def trigger_advertising_report(read_json):
    """
    手动触发广告效果日报生成

    请求体 (JSON):
        period   (必填) 日期，如 2026-05-18
        shop_id  (可选) 指定店铺
    """
    try:
        data = read_json() or {}
        period = data.get('period', '').strip()
        shop_id = data.get('shop_id')

        if not period:
            return ({"status": "error", "message": "period 参数必填"}), 400

        result = generate_advertising_daily(period, shop_id)
        return ({"status": "success", "message": "生成完成", "data": result})
    except Exception as e:
        print(f"[trigger_advertising_report] error: {e}")
        return ({"status": "error", "message": str(e)}), 500
