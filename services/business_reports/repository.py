"""报表生成记录、参与店铺和商品读取。"""
from core.database import get_db_connection


def _log_generation_start(report_type, period, shop_id=0):
    """
    记录生成开始

    简介: 向 report_generation_log 插入一条 running 状态记录，返回 log_id。
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                INSERT INTO report_generation_log (report_type, period, shop_id, status, started_at)
                VALUES (%s, %s, %s, 'running', NOW())
            """, (report_type, period, shop_id))
            log_id = cursor.lastrowid
        conn.commit()
        return log_id
    except Exception:
        conn.rollback()
        return None
    finally:
        conn.close()


def _log_generation_end(log_id, status, affected_rows=0, error_message=None):
    """
    记录生成结束

    简介: 更新 report_generation_log 的状态、完成时间和影响行数。
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                UPDATE report_generation_log
                SET status = %s, completed_at = NOW(), affected_rows = %s, error_message = %s
                WHERE id = %s
            """, (status, affected_rows, error_message, log_id))
        conn.commit()
    except Exception:
        conn.rollback()
    finally:
        conn.close()


def _get_active_shops(cursor, shop_id=None):
    """获取活跃店铺 ID 列表"""
    if shop_id is not None:
        cursor.execute("SELECT id FROM amazon_shops WHERE id = %s AND status = 1", (shop_id,))
    else:
        cursor.execute("SELECT id FROM amazon_shops WHERE status = 1")
    return [r['id'] for r in cursor.fetchall()]


def _shop_products(cursor, sid, sku=None):
    # 店铺产品关联只补本店在售及历史 Listing，避免把其他店的无销量商品写入本店。
    cursor.execute("""SELECT p.asin,p.seller_sku AS sku,p.product_name FROM product_sales p
        WHERE p.shop_id=%s AND p.status=1 AND p.asin IS NOT NULL AND p.asin<>''
        AND EXISTS (SELECT 1 FROM amazon_listings l WHERE l.shop_id=%s
            AND l.marketplace_id='ATVPDKIKX0DER' AND BINARY l.sku=p.seller_sku AND BINARY l.asin=p.asin)
        AND (%s IS NULL OR BINARY p.seller_sku=BINARY %s)""",(sid,sid,sku,sku))
    return list(cursor.fetchall())
