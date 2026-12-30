"""SKU 利润、排行和汇总。"""
from services.permissions.shop_scope import current as shop_scope
from datetime import datetime, timedelta
from core.database import get_db_connection
from services.business_reports import calendar, checks, changes
from services.business_reports.daily import generate_business_daily, generate_sku_profit
from services.business_reports.filters import _to_json_serializable, _parse_pagination, _get_shop_id_optional


def list_sku_profit(query_args):
    """
    分页查询 SKU 利润表

    简介: 按 ASIN/SKU 查询指定周期内的利润数据，支持关键词搜索。
    """
    try:
        keyword = query_args.get('keyword', '').strip() or None
        asin = query_args.get('asin', '').strip() or None
        sku = query_args.get('sku', '').strip() or None
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)
        page, page_size = _parse_pagination(query_args)

        conn = get_db_connection()
        try:
            where_clauses = []
            params = []

            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s")
                params.append(shop_id)
            if keyword:
                where_clauses.append("(asin LIKE %s OR sku LIKE %s OR product_name LIKE %s)")
                params.extend([f"%{keyword}%", f"%{keyword}%", f"%{keyword}%"])
            if asin:
                where_clauses.append("asin = %s")
                params.append(asin)
            if sku:
                where_clauses.append("sku = %s")
                params.append(sku)
            if start_date:
                where_clauses.append("report_date >= %s")
                params.append(start_date)
            if end_date:
                where_clauses.append("report_date <= %s")
                params.append(end_date)

            where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

            with conn.cursor() as cursor:
                cursor.execute(f"SELECT COUNT(*) AS total FROM sku_profit {where_sql}", params)
                total = cursor.fetchone()['total']

            offset = (page - 1) * page_size
            with conn.cursor() as cursor:
                sql = f"""
                    SELECT * FROM sku_profit
                    {where_sql}
                    ORDER BY report_date DESC, net_profit DESC, id ASC
                    LIMIT %s OFFSET %s
                """
                cursor.execute(sql, params + [page_size, offset])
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
    except Exception as e:
        print(f"[list_sku_profit] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def sku_profit_summary(query_args):
    """
    SKU 利润汇总统计

    简介: 对筛选范围内的 SKU 利润做 SUM 聚合。
    """
    try:
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)

        conn = get_db_connection()
        try:
            where_clauses = []
            params = []
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s")
                params.append(shop_id)
            if start_date:
                where_clauses.append("report_date >= %s")
                params.append(start_date)
            if end_date:
                where_clauses.append("report_date <= %s")
                params.append(end_date)

            where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT
                        COUNT(DISTINCT asin) AS asin_count,
                        SUM(sales_amount) AS total_sales,
                        SUM(net_profit) AS total_net_profit,
                        AVG(profit_margin) AS avg_profit_margin,
                        SUM(ad_cost) AS total_ad_cost,
                        SUM(headway_cost) AS total_headway_cost,
                        SUM(ad_sales) AS total_ad_sales,
                        SUM(ad_orders) AS total_ad_orders,
                        CASE WHEN SUM(ad_sales) > 0 THEN SUM(ad_cost) / SUM(ad_sales) ELSE 0 END AS avg_ad_acos,
                        CASE WHEN SUM(sales_amount) > 0 THEN SUM(ad_cost) / SUM(sales_amount) ELSE 0 END AS tacos
                    FROM sku_profit
                    {where_sql}
                """, params)
                summary = cursor.fetchone()

            return ({
                "status": "success",
                "data": _to_json_serializable(summary),
            })
        finally:
            conn.close()
    except Exception as e:
        print(f"[sku_profit_summary] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def sku_profit_top(query_args):
    """
    SKU 利润排行

    简介: 按净利润/利润率/销售额等维度排序，返回 Top N。
    """
    try:
        sort_by = query_args.get('sort_by', 'net_profit').strip()
        sort_dir = query_args.get('sort_dir', 'desc').strip().lower()
        limit = int(query_args.get('limit', 10))
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)

        allowed_sort = {'net_profit', 'profit_margin', 'sales_amount', 'gross_profit', 'sales_qty'}
        if sort_by not in allowed_sort:
            sort_by = 'net_profit'
        if sort_dir not in ('asc', 'desc'):
            sort_dir = 'desc'
        if limit < 1 or limit > 100:
            limit = 10

        conn = get_db_connection()
        try:
            where_clauses = []
            params = []
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s")
                params.append(shop_id)
            if start_date:
                where_clauses.append("report_date >= %s")
                params.append(start_date)
            if end_date:
                where_clauses.append("report_date <= %s")
                params.append(end_date)

            where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT
                        asin,
                        sku,
                        product_name,
                        SUM(sales_qty) AS sales_qty,
                        SUM(sales_amount) AS sales_amount,
                        SUM(net_profit) AS net_profit,
                        AVG(profit_margin) AS profit_margin,
                        SUM(gross_profit) AS gross_profit,
                        SUM(ad_cost) AS ad_cost,
                        SUM(ad_sales) AS ad_sales,
                        SUM(ad_orders) AS ad_orders,
                        CASE WHEN SUM(ad_sales) > 0 THEN SUM(ad_cost) / SUM(ad_sales) ELSE 0 END AS ad_acos,
                        CASE WHEN SUM(sales_amount) > 0 THEN SUM(ad_cost) / SUM(sales_amount) ELSE 0 END AS tacos
                    FROM sku_profit
                    {where_sql}
                    GROUP BY asin, sku, product_name
                    ORDER BY {sort_by} {sort_dir}, asin ASC, sku ASC, product_name ASC
                    LIMIT %s
                """, params + [limit])
                rows = cursor.fetchall()

            return ({
                "status": "success",
                "data": _to_json_serializable(rows),
            })
        finally:
            conn.close()
    except Exception as e:
        print(f"[sku_profit_top] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def sku_profit_aggregate(query_args):
    try:
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)
        keyword = query_args.get('keyword', '').strip() or None
        page, page_size = _parse_pagination(query_args)

        conn = get_db_connection()
        try:
            where_clauses = []
            params = []
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s"); params.append(shop_id)
            if start_date:
                where_clauses.append("report_date >= %s"); params.append(start_date)
            if end_date:
                where_clauses.append("report_date <= %s"); params.append(end_date)
            if keyword:
                where_clauses.append("(asin LIKE %s OR sku LIKE %s OR product_name LIKE %s)")
                params.extend([f"%{keyword}%", f"%{keyword}%", f"%{keyword}%"])
            where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT COUNT(*) AS total
                    FROM (
                        SELECT 1 FROM sku_profit
                        {where_sql}
                        GROUP BY asin, sku, product_name
                    ) AS product_groups
                """, params)
                total = cursor.fetchone()['total']

            offset = (page - 1) * page_size
            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT
                        sku,
                        asin,
                        product_name,
                        SUM(sales_qty) AS sales_qty,
                        SUM(sales_amount) AS sales_amount,
                        CASE WHEN SUM(sales_qty) > 0 THEN SUM(sales_amount) / SUM(sales_qty) ELSE 0 END AS avg_selling_price,
                        SUM(product_cost) AS product_cost,
                        SUM(fba_fees) AS fba_fees,
                        SUM(platform_fees) AS platform_fees,
                        SUM(ad_cost) AS ad_cost,
                        SUM(headway_cost) AS headway_cost,
                        SUM(refund_amount) AS refund_amount,
                        SUM(gross_profit) AS gross_profit,
                        SUM(net_profit) AS net_profit,
                        CASE WHEN SUM(sales_amount) > 0 THEN SUM(net_profit) / SUM(sales_amount) ELSE 0 END AS profit_margin,
                        SUM(ad_sales) AS ad_sales,
                        SUM(ad_orders) AS ad_orders,
                        CASE WHEN SUM(ad_sales) > 0 THEN SUM(ad_cost) / SUM(ad_sales) ELSE 0 END AS ad_acos,
                        CASE WHEN SUM(sales_amount) > 0 THEN SUM(ad_cost) / SUM(sales_amount) ELSE 0 END AS tacos
                    FROM sku_profit
                    {where_sql}
                    GROUP BY asin, sku, product_name
                    ORDER BY net_profit DESC, asin ASC, sku ASC, product_name ASC
                    LIMIT %s OFFSET %s
                """, params + [page_size, offset])
                rows = cursor.fetchall()

            return ({
                "status": "success",
                "data": {"list": _to_json_serializable(rows), "total": total}
            })
        finally:
            conn.close()
    except Exception as e:
        print(f"[sku_profit_aggregate] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def trigger_sku_profit(read_json):
    """
    手动触发 SKU 利润表生成（按天生成，支持日期范围）
    """
    try:
        data = read_json() or {}
        period_start = data.get('period_start', '').strip() or data.get('report_date', '').strip()
        period_end = data.get('period_end', '').strip() or period_start
        shop_id = data.get('shop_id')

        if not period_start:
            return ({"status": "error", "message": "period_start 或 report_date 必填"}), 400

        from datetime import timedelta
        start = datetime.strptime(period_start, '%Y-%m-%d')
        end = datetime.strptime(period_end, '%Y-%m-%d')
        if start>end or end.date()>calendar.closed_day():
            return dict(status='error',message='日期范围无效或站点业务日尚未结束'),400
        d = start
        total = 0
        while d <= end:
            result = generate_sku_profit(d.strftime('%Y-%m-%d'), shop_id)
            total += result.get('affected_rows', 0)
            d += timedelta(days=1)

        return ({"status": "success", "message": f"完成 {total} 条", "data": result})
    except Exception as e:
        print(f"[trigger_sku_profit] error: {e}")
        return ({"status": "error", "message": str(e)}), 500
