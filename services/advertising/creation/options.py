"""创建向导可用的组合与商品。"""
from core.database import get_db_connection
from services.shops.clients import get_ads_api_client


def create_portfolios(query_args):
    shop_id = query_args.get("shop_id", "").strip()
    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400
    try:
        client = get_ads_api_client(int(shop_id))
        portfolios = client.list_portfolios()
        return ({"status": "success", "data": portfolios})
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def create_search_products(query_args):
    shop_id = query_args.get("shop_id", "").strip()
    search = query_args.get("search", "").strip()
    search_type = query_args.get("search_type", "ASIN").strip().upper()

    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            if search_type == "SELLER_SKU":
                c.execute("""
                    SELECT asin, sku, item_name, main_image_url, list_price
                    FROM amazon_listings
                    WHERE shop_id = %s AND sku LIKE %s
                    ORDER BY sku LIMIT 50
                """, (shop_id, f"%{search}%"))
            else:
                c.execute("""
                    SELECT asin, sku, item_name, main_image_url, list_price
                    FROM amazon_listings
                    WHERE shop_id = %s AND asin LIKE %s
                    ORDER BY asin LIMIT 50
                """, (shop_id, f"%{search}%"))
            rows = c.fetchall()

        return ({"status": "success", "data": [dict(r) for r in rows]})
    finally:
        conn.close()
