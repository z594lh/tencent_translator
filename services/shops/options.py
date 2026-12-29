"""店铺与人员选项。"""
from core.database import get_db_connection


def option_shops():
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, shop_name, marketplace_id FROM amazon_shops WHERE status = 1 ORDER BY shop_name")
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500
