"""采购与运单超期完结。扫描候选，逐单加锁复核并入账。"""
from core.database import get_db_connection
from services.accounting.entries import sync_expense
from services.incident_center import report
from services.procurement.orders import PURCHASE_ORDER_STATUS_INITIAL, PURCHASE_ORDER_STATUS_COMPLETED
from services.logistics.waybills import WAYBILL_STATUS_INITIAL, WAYBILL_STATUS_COMPLETED


def complete_overdue():
    # 表名和列名只来自这份固定清单。
    sources = (
        ('purchase_orders', 'order_no', 'total_amount', 'purchase_order',
         PURCHASE_ORDER_STATUS_INITIAL, PURCHASE_ORDER_STATUS_COMPLETED),
        ('logistics_waybills', 'waybill_no', 'total_cost_cny', 'logistics_waybill',
         WAYBILL_STATUS_INITIAL, WAYBILL_STATUS_COMPLETED),
    )
    counts = {}
    failures = 0
    conn = get_db_connection()
    try:
        for table, number, amount, source, initial, final in sources:
            counts[source] = 0
            due = "status = %s AND created_at <= DATE_SUB(NOW(), INTERVAL 10 DAY)"
            with conn.cursor() as cursor:
                cursor.execute(f"SELECT id FROM {table} WHERE {due} ORDER BY id", (initial,))
                ids = [r['id'] for r in cursor.fetchall()]
            conn.rollback()
            for key in ids:
                try:
                    with conn.cursor() as cursor:
                        cursor.execute(f"SELECT {number}, {amount} FROM {table} WHERE id=%s AND {due} FOR UPDATE",
                                       (key, initial))
                        row = cursor.fetchone()
                        if row is None:
                            conn.rollback()
                            continue
                        cursor.execute(f"UPDATE {table} SET status=%s WHERE id=%s", (final, key))
                        sync_expense(conn, source, row[number], row[amount], True, automatic=True)
                    conn.commit()
                    counts[source] += 1
                except Exception as exc:
                    conn.rollback()
                    failures += 1
                    report('accounting','completion_failed','超期单据完结失败，请核对入账状态',
                           feature=source,source=source,ref=key,transaction_id=key,level='critical',error=exc)
                    print(f"[Cron] {source} id={key} 完结失败，已回滚 {type(exc).__name__}")
        if failures:
            raise RuntimeError(f"超期单据有 {failures} 条未完成，详见本次日志")
        return counts
    finally:
        conn.close()
