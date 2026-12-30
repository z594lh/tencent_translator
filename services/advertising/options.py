"""活动、广告组及广告商品选项。"""
from services.permissions.shop_scope import current as shop_scope
from core.database import get_db_connection


def option_ad_campaigns(query_args):
    """广告活动下拉：从原始数据去重 campaign_id + campaign_name"""
    try:
        shop_id = query_args.get('shop_id', '').strip()
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                if shop_id:
                    cursor.execute("""
                        SELECT DISTINCT campaign_id, MAX(campaign_name) AS campaign_name
                        FROM amazon_ads_raw_reports
                        WHERE shop_id = %s AND campaign_id != ''
                        GROUP BY campaign_id
                        ORDER BY campaign_name
                    """, (shop_id,))
                else:
                    cursor.execute(f"""
                        SELECT DISTINCT campaign_id, MAX(campaign_name) AS campaign_name
                        FROM amazon_ads_raw_reports
                        WHERE {shop_scope().condition('shop_id')} AND campaign_id != ''
                        GROUP BY campaign_id
                        ORDER BY campaign_name
                    """)
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def option_ad_groups(query_args):
    """广告组下拉：按 campaign_id 联动筛选"""
    try:
        shop_id = query_args.get('shop_id', '').strip()
        campaign_id = query_args.get('campaign_id', '').strip()
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                where = ["ad_group_id != ''"]
                params = []
                where.append(shop_scope().condition('shop_id'))
                if shop_id:
                    where.append("shop_id = %s")
                    params.append(shop_id)
                if campaign_id:
                    where.append("campaign_id = %s")
                    params.append(campaign_id)
                where_sql = "WHERE " + " AND ".join(where)
                cursor.execute(f"""
                    SELECT DISTINCT ad_group_id, MAX(ad_group_name) AS ad_group_name
                    FROM amazon_ads_raw_reports
                    {where_sql}
                    GROUP BY ad_group_id
                    ORDER BY ad_group_name
                """, params)
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def option_ad_asins(query_args):
    """推广ASIN下拉：按 campaign_id 联动筛选"""
    try:
        shop_id = query_args.get('shop_id', '').strip()
        campaign_id = query_args.get('campaign_id', '').strip()
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                where = ["advertised_asin != ''"]
                params = []
                where.append(shop_scope().condition('shop_id'))
                if shop_id:
                    where.append("shop_id = %s")
                    params.append(shop_id)
                if campaign_id:
                    where.append("campaign_id = %s")
                    params.append(campaign_id)
                where_sql = "WHERE " + " AND ".join(where)
                cursor.execute(f"""
                    SELECT DISTINCT advertised_asin AS asin,
                           MAX(advertised_sku) AS sku
                    FROM amazon_ads_raw_reports
                    {where_sql}
                     GROUP BY advertised_asin
                     ORDER BY advertised_asin
                 """, params)
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500
