"""采购与商品下拉选项。"""
from core.database import get_db_connection
from services.permissions.shop_scope import current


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
                cursor.execute(f"""
                    SELECT p.id,p.binding_id,p.shop_id,p.marketplace_id,s.shop_name,p.fnsku,
                           p.declare_name_en,p.model,p.seller_sku,COALESCE(p.product_name,p.declare_name_cn,'') product_name
                    FROM product_sales p JOIN amazon_shops s ON s.id=p.shop_id
                    WHERE p.status=1 AND {current().condition('p.shop_id')}
                    ORDER BY p.created_at DESC,p.binding_id DESC
                """)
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
