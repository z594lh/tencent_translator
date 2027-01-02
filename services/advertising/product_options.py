"""投放商品选择。"""
from core.database import get_db_connection
from services.permissions.shop_scope import current as shop_scope


def option_ad_products(query_args):
    """广告商品下拉：支持 campaign_id / ad_group_id 联动筛选"""
    try:
        shop_id = query_args.get('shop_id', '').strip()
        campaign_id = query_args.get('campaign_id', '').strip()
        ad_group_id = query_args.get('ad_group_id', '').strip()
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                where = ["r.advertised_asin != ''", shop_scope().condition("r.shop_id")]
                params = []
                if shop_id:
                    where.append("r.shop_id = %s"); params.append(shop_id)
                if campaign_id:
                    where.append("campaign_id = %s"); params.append(campaign_id)
                if ad_group_id:
                    where.append("ad_group_id = %s"); params.append(ad_group_id)
                where_sql = "WHERE " + " AND ".join(where)
                cursor.execute(f"""
                    SELECT DISTINCT r.advertised_asin AS asin,
                           MAX(r.advertised_sku) AS sku,
                           MAX(p.product_name) AS product_name
                    FROM amazon_ads_raw_reports r
                    LEFT JOIN product_sales p ON p.shop_id=r.shop_id AND p.seller_sku=r.advertised_sku COLLATE utf8mb4_bin AND BINARY p.seller_sku=BINARY r.advertised_sku AND BINARY p.asin=BINARY r.advertised_asin AND p.status = 1
                    {where_sql}
                    GROUP BY r.advertised_asin
                    ORDER BY r.advertised_asin
                """, params)
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500
