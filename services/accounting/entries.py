"""来源单据入账及记账日志。"""
import json
from datetime import datetime
from decimal import Decimal


# ============================================================
# 工具: 序列化（Decimal / datetime → JSON-safe）
# ============================================================
def _to_json_serializable(obj):
    if isinstance(obj, dict):
        return {k: _to_json_serializable(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_to_json_serializable(v) for v in obj]
    if isinstance(obj, Decimal):
        return float(obj)
    if hasattr(obj, 'isoformat'):
        return obj.isoformat()
    return obj


# ============================================================
# 工具: 操作日志
# ============================================================
def log_transaction_action(conn, transaction_id, action, user_id, old_data=None, new_data=None):
    with conn.cursor() as cursor:
        cursor.execute("""
            INSERT INTO transaction_logs (transaction_id, action, user_id, old_data, new_data)
            VALUES (%s, %s, %s, %s, %s)
        """, (transaction_id, action, user_id,
              json.dumps(_to_json_serializable(old_data), ensure_ascii=False) if old_data else None,
              json.dumps(_to_json_serializable(new_data), ensure_ascii=False) if new_data else None))


# ============================================================
# 跨模块 API: 供其他模块在事务内创建交易记录
# ============================================================
def create_transaction_for_source(conn, category, amount, date, remark, source_type, source_no, account_type='company'):
    """
    供其他模块调用的交易记录创建函数（在已有事务中调用）。
    transaction_type 固定为 'expense'。
    返回新创建的 transaction id，失败时由调用方回滚。
    """
    with conn.cursor() as cursor:
        cursor.execute("""
            INSERT INTO transactions
            (transaction_type, user_id, date, category, source_type, source_no, amount, remark, has_invoice, account_type, reimbursed, created_by, updated_by)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 0, %s, 0, %s, %s)
        """, ('expense', 0, date, category, source_type, source_no, amount, remark, account_type, 0, 0))
        new_id = cursor.lastrowid

    log_transaction_action(
        conn, new_id, 'CREATE', 0,
        old_data=None,
        new_data={'transaction_type': 'expense', 'date': str(date), 'category': category,
                  'source_type': source_type, 'source_no': source_no,
                  'amount': float(amount), 'remark': remark, 'account_type': account_type}
    )
    return new_id


def sync_expense(conn, source, number, amount, completed, *, automatic=False, previous=None):
    """单据行已由调用方锁定。状态、来源支出与日志统一提交，禁止在这里提交连接。"""
    category, label = {'purchase_order': ('purchase', '进货单'),
                       'logistics_waybill': ('logistics', '运单')}[source]
    if not (previous or number):
        return
    with conn.cursor() as cursor:
        cursor.execute("SELECT id, amount FROM transactions WHERE source_type=%s AND source_no=%s FOR UPDATE",
                       (source, previous or number))
        rows = cursor.fetchall()
        if len(rows) > 1:
            raise ValueError('该单据已有多笔关联支出，需先核对')
        old = rows[0] if rows else None
        if not completed or not number:
            if old:
                cursor.execute("DELETE FROM transactions WHERE id=%s", (old['id'],))
                log_transaction_action(conn, old['id'], 'DELETE', 0, old_data=old)
            return
        if previous and previous != number:
            cursor.execute("SELECT id FROM transactions WHERE source_type=%s AND source_no=%s FOR UPDATE",
                           (source, number))
            if cursor.fetchone():
                raise ValueError('新单号已有关联支出，请先核对')
        value = Decimal(str(amount or 0))
        if old:
            if not automatic and (old['amount'] != value or (previous and previous != number)):
                cursor.execute("UPDATE transactions SET amount=%s, source_no=%s WHERE id=%s",
                               (value, number, old['id']))
                log_transaction_action(conn, old['id'], 'UPDATE', 0,
                                       old_data={'amount': old['amount'], 'source_no': previous or number},
                                       new_data={'amount': value, 'source_no': number})
            return old['id']
        remark = f"{label} {number}" + ('（自动完结）' if automatic else '')
        return create_transaction_for_source(conn, category, value, datetime.now().strftime('%Y-%m-%d'),
                                             remark, source, number)
