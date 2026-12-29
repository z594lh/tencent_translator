"""收支分类选择。"""
from core.database import get_db_connection


def option_transaction_categories(query_args):
    """交易分类下拉框，支持 ?type=expense/income/adjustment 筛选"""
    try:
        cat_type = query_args.get('type', '').strip()
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                if cat_type:
                    cursor.execute("""
                        SELECT id, code, name, type, color, sort_order, is_active
                        FROM transaction_categories
                        WHERE is_active = 1 AND type IN (%s, 'all')
                        ORDER BY sort_order ASC, id ASC
                    """, (cat_type,))
                else:
                    cursor.execute("""
                        SELECT id, code, name, type, color, sort_order, is_active
                        FROM transaction_categories
                        WHERE is_active = 1
                        ORDER BY sort_order ASC, id ASC
                    """)
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500
