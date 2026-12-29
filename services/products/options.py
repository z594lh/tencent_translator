"""选品筛选项。"""
from core.database import get_db_connection


def option_product_board_filters():
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT DISTINCT amazon_status FROM product_board
                    WHERE amazon_status IS NOT NULL AND amazon_status != ''
                    ORDER BY amazon_status
                """)
                rows = [r['amazon_status'] for r in cursor.fetchall()]
                return ({"status": "success", "data": {"amazon_statuses": rows}})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500
