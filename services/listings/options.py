"""Listing 变体选择。"""
from core.database import get_db_connection


def option_amazon_listing_variants(query_args, sku):
    """
    获取与指定 SKU 同父体下的其他子体（排除自身）
    查询参数（必填）:
        shop_id  - 店铺ID
    """
    try:
        shop_id = query_args.get('shop_id', '').strip()
        if not shop_id:
            return ({"status": "error", "message": "请提供 shop_id"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT parent_sku, parentage_level
                    FROM amazon_listings
                    WHERE shop_id = %s AND sku = %s AND is_deleted = 0
                """, (shop_id, sku))
                row = cursor.fetchone()

                if not row:
                    return ({"status": "error", "message": f"Listing {sku} 不存在"}), 404

                parent_sku = (row.get('parent_sku') or '').strip()
                if not parent_sku:
                    return ({
                        "status": "success",
                        "data": {"parent_sku": "", "variants": []}
                    })

                cursor.execute("""
                    SELECT l.sku, l.item_name, l.asin, l.parent_sku, l.marketplace_id, l.status, l.parentage_level,
                           COALESCE(p.product_name, '') AS product_name
                    FROM amazon_listings l
                    LEFT JOIN products p ON p.seller_sku COLLATE utf8mb4_unicode_ci = l.sku AND p.status = 1
                    WHERE l.shop_id = %s AND l.parent_sku = %s AND l.sku != %s AND l.is_deleted = 0
                    ORDER BY l.sku ASC
                """, (shop_id, parent_sku, sku))
                variants = cursor.fetchall()

                return ({
                    "status": "success",
                    "data": {
                        "parent_sku": parent_sku,
                        "variants": variants
                    }
                })
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500
