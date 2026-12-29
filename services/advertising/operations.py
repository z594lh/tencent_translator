"""广告操作记录，沿用当前执行人。"""
from core.database import get_db_connection
from services.permissions import identity as operation_identity


def _log_operation(shop_id, campaign_id, entity_type, entity_id, action,
                   status=1, error_message=None, key_type=None):
    try:
        user_id = operation_identity.ads_state().get("user_id")
    except (RuntimeError, AttributeError):
        user_id = None
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("""
                INSERT INTO amazon_ads_operation_logs
                    (shop_id, user_id, campaign_id, entity_type, entity_id,
                     key_type, action, status, error_message)
                VALUES (%s,%s,%s,%s,%s, %s,%s,%s,%s)
            """, (shop_id, user_id, campaign_id, entity_type, entity_id,
                  key_type, action, status, error_message))
        conn.commit()
    finally:
        conn.close()
