"""按店铺读取库存周转与统计。"""
from services.permissions.shop_scope import current as shop_scope
from core.database import get_db_connection
from services.business_reports.filters import _to_json_serializable, _parse_pagination, _get_shop_id_optional


def list_inventory_turnover(query_args):
    """
    分页查询库存周转列表

    简介: 按 SKU 查询库存现状、销售速度和周转天数，支持按滞销/缺货状态过滤。
    """
    try:
        keyword = query_args.get('keyword', '').strip() or None
        sku = query_args.get('sku', '').strip() or None
        status = query_args.get('status', '').strip() or None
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
                where_clauses.append("(sku LIKE %s OR asin LIKE %s OR product_name LIKE %s)")
                params.extend([f"%{keyword}%", f"%{keyword}%", f"%{keyword}%"])
            if sku:
                where_clauses.append("sku = %s")
                params.append(sku)
            if status:
                where_clauses.append("stock_status = %s")
                params.append(status)

            where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

            with conn.cursor() as cursor:
                cursor.execute(f"SELECT stock_status,turnover_days,COUNT(*) AS n FROM v_inventory_turnover {where_sql} GROUP BY stock_status,turnover_days", params)
                distribution = cursor.fetchall()
                total = sum(r['n'] for r in distribution)

            offset = (page - 1) * page_size
            with conn.cursor() as cursor:
                sql = f"""
                    SELECT * FROM v_inventory_turnover
                    {where_sql}
                    ORDER BY sales_30d DESC, turnover_days ASC, shop_id, sku
                    LIMIT %s OFFSET %s
                """
                cursor.execute(sql, params + [page_size, offset])
                rows = cursor.fetchall()

            return ({
                "status": "success",
                "data": {
                    "list": _to_json_serializable(rows),
                    "total": total,
                    "distribution": list(distribution),
                    "page": page,
                    "page_size": page_size,
                }
            })
        finally:
            conn.close()
    except Exception as e:
        print(f"[list_inventory_turnover] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def inventory_turnover_by_status(query_args):
    try:
        status = query_args.get('status', '').strip()
        keyword = query_args.get('keyword', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)
        page, page_size = _parse_pagination(query_args)

        if not status:
            return ({"status": "error", "message": "缺少 status 参数"}), 400

        conn = get_db_connection()
        try:
            where_clauses = ["stock_status = %s"]
            params = [status]
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s"); params.append(shop_id)
            if keyword:
                where_clauses.append("(sku LIKE %s OR asin LIKE %s OR product_name LIKE %s)")
                params.extend([f"%{keyword}%", f"%{keyword}%", f"%{keyword}%"])
            where_sql = "WHERE " + " AND ".join(where_clauses)

            with conn.cursor() as cursor:
                cursor.execute(f"SELECT COUNT(*) AS total FROM v_inventory_turnover {where_sql}", params)
                total = cursor.fetchone()['total']

            offset = (page - 1) * page_size
            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT sku, asin, product_name, current_stock, turnover_days,
                           last_sale_date, days_without_sale
                    FROM v_inventory_turnover
                    {where_sql}
                    ORDER BY turnover_days DESC, shop_id, sku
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
        print(f"[inventory_turnover_by_status] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def inventory_turnover_stats(query_args):
    """
    库存周转统计

    简介: 按库存状态（正常/滞销/缺货/预警）汇总 SKU 数量、库存量、货值。
    """
    try:
        shop_id = _get_shop_id_optional(query_args)

        conn = get_db_connection()
        try:
            where_clauses = []
            params = []
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s")
                params.append(shop_id)

            where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT
                        stock_status,
                        COUNT(*) AS count,
                        SUM(current_stock) AS total_stock,
                        CASE WHEN SUM(current_stock)=0 THEN 0
                             ELSE SUM(CASE WHEN cost_complete=1 AND current_stock>0 THEN inventory_value END) END AS total_value,
                        SUM(CASE WHEN cost_complete=0 AND current_stock>0 THEN 1 ELSE 0 END) AS unpriced
                    FROM v_inventory_turnover
                    {where_sql}
                    GROUP BY stock_status
                """, params)
                status_stats = cursor.fetchall()

                cursor.execute(f"""
                    SELECT
                        COUNT(*) AS total_sku,
                        SUM(current_stock) AS total_stock,
                        SUM(inbound_qty) AS total_inbound,
                        CASE WHEN SUM(current_stock)=0 THEN 0
                             ELSE SUM(CASE WHEN cost_complete=1 AND current_stock>0 THEN inventory_value END) END AS total_inventory_value,
                        SUM(CASE WHEN cost_complete=0 AND current_stock>0 THEN 1 ELSE 0 END) AS unpriced,
                        SUM(CASE WHEN stock_status = 'normal' THEN 1 ELSE 0 END) AS normal_count,
                        SUM(CASE WHEN stock_status = 'exception' THEN 1 ELSE 0 END) AS exception_count,
                        SUM(CASE WHEN stock_status = 'out_of_stock' THEN 1 ELSE 0 END) AS out_of_stock_count,
                        SUM(CASE WHEN stock_status = 'slow' THEN 1 ELSE 0 END) AS slow_count,
                        SUM(CASE WHEN stock_status = 'warning' THEN 1 ELSE 0 END) AS warning_count
                    FROM v_inventory_turnover
                    {where_sql}
                """, params)
                overall = cursor.fetchone()
                cursor.execute("SELECT COUNT(*) AS n FROM v_inventory_classified WHERE missing_since IS NOT NULL AND catalog_state<>'history'"
                               + " AND " + shop_scope().condition("shop_id") + (" AND shop_id=%s" if shop_id is not None else ""), params)
                overall['missing_count'] = cursor.fetchone()['n']

            return ({
                "status": "success",
                "data": {
                    "overall": _to_json_serializable(overall),
                    "by_status": _to_json_serializable(status_stats),
                }
            })
        finally:
            conn.close()
    except Exception as e:
        print(f"[inventory_turnover_stats] error: {e}")
        return ({"status": "error", "message": str(e)}), 500
