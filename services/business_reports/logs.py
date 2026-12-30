"""报表生成记录查询。"""
from services.permissions.shop_scope import current as shop_scope
from core.database import get_db_connection
from services.business_reports.filters import _to_json_serializable, _parse_pagination


def list_generation_logs(query_args):
    """
    查询报表生成日志

    简介: 查看历史报表生成记录，按类型/状态过滤，用于排查生成失败原因。
    """
    try:
        report_type = query_args.get('report_type', '').strip() or None
        status = query_args.get('status', '').strip() or None
        page, page_size = _parse_pagination(query_args)

        conn = get_db_connection()
        try:
            where_clauses = [shop_scope().condition('shop_id')]
            params = []
            if report_type:
                where_clauses.append("report_type = %s")
                params.append(report_type)
            if status:
                where_clauses.append("status = %s")
                params.append(status)

            where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

            with conn.cursor() as cursor:
                cursor.execute(f"SELECT COUNT(*) AS total FROM report_generation_log {where_sql}", params)
                total = cursor.fetchone()['total']

            offset = (page - 1) * page_size
            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT * FROM report_generation_log
                    {where_sql}
                    ORDER BY started_at DESC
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
    except Exception as e:
        print(f"[list_generation_logs] error: {e}")
        return ({"status": "error", "message": str(e)}), 500
