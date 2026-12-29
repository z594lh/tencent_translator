"""采购与商品下拉选项。"""
from core.database import get_db_connection


def option_suppliers():
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, name,remark FROM suppliers WHERE status = 1 ORDER BY name")
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def option_products():
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT id, fnsku,declare_name_en,model,seller_sku, COALESCE(product_name, declare_name_cn, '') as product_name
                    FROM products WHERE status = 1
                    ORDER BY created_at desc
                """)
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def option_product_categories():
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, category_cn FROM category_commission_rates ORDER BY category_cn")
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def option_logistics_providers():
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, name FROM logistics_providers WHERE status = 1 ORDER BY created_at DESC")
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def option_users():
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, username, nickname FROM users WHERE status = 1 ORDER BY created_at desc")
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500
