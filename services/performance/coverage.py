"""人员绩效可选店铺与 SKU 日报的日期边界。"""
from services.permissions.shop_scope import current as shop_scope
from core.database import get_db_connection


def active_shops():
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            for schema_table in ('listing_responsibility_scopes','listing_responsibility_history',
                          'listing_responsibility_audit'):
                cursor.execute('SELECT id FROM '+schema_table+' LIMIT 0')
            cursor.execute(f"""
                SELECT s.id,s.shop_name,s.marketplace_id,s.region,
                       MIN(p.report_date) AS sku_report_date_from,
                       MAX(p.report_date) AS sku_report_date_to
                FROM amazon_shops s
                LEFT JOIN sku_profit p ON p.shop_id=s.id
                WHERE s.status=1 AND {shop_scope().condition('s.id')}
                GROUP BY s.id,s.shop_name,s.marketplace_id,s.region
                ORDER BY s.id
            """)
            shops = cursor.fetchall()
        return shops
    finally:
        conn.close()
