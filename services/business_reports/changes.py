"""源业务事务内登记单店购买日。只比较影响经营报表的字段，忽略同步时间等噪声。"""
from uuid import uuid4
from services.amazon_finance.accounts import accounts
from .calendar import DAY, as_day, closed_day, purchase_day, supported


def current(cur, sid):
    return next((a for key,_,a in accounts(cur) if str(key) == str(sid) and supported(a)),None)


def enqueue(cur, account, dates, *, replace=True):
    if not supported(account):
        return
    dates = sorted({as_day(day) for day in dates if day})
    if not dates:
        return
    update = ('change_id=VALUES(change_id),requested_at=VALUES(requested_at),attempts=0'
              if replace else 'change_id=change_id')
    cur.executemany("""INSERT INTO amazon_finance_report_queue
        (scope_id,shop_id,report_date,change_id,requested_at) VALUES (%s,%s,%s,%s,UTC_TIMESTAMP())
        ON DUPLICATE KEY UPDATE """+update,[(account.scope,account.id,day,uuid4().hex) for day in dates])


def orders(cur, account, ids):
    if not supported(account) or not ids:
        return {}
    cur.execute("""SELECT amazon_order_id,purchase_date,order_status,order_total_amount,
        order_total_currency_code,is_business_order,is_replacement_order,replaced_order_id,
        fulfillment_channel,number_of_items_shipped,number_of_items_unshipped
        FROM amazon_orders WHERE shop_id=%s AND marketplace_id=%s AND amazon_order_id IN %s""",
        (account.id,account.market,tuple(ids)))
    return {r['amazon_order_id']:r for r in cur.fetchall()}


def changed_orders(cur, a, ids, before=None):
    after = orders(cur,a,ids)
    before = before or {}
    dates = {purchase_day(row['purchase_date'],a.zone)
             for key in after.keys() | before.keys() if before.get(key)!=after.get(key)
             for row in (before.get(key),after.get(key)) if row and row['purchase_date']}
    enqueue(cur,a,dates)


def item_snapshot(cur, sid, oid):
    cur.execute("""SELECT order_item_id,marketplace_id,asin,seller_sku,quantity_ordered,quantity_shipped,
        item_price_amount,item_price_currency_code,promotion_discount_amount,promotion_discount_currency_code
        FROM amazon_order_items WHERE shop_id=%s AND amazon_order_id=%s ORDER BY id""",(sid,oid))
    return cur.fetchall()


def inspect_history(db):
    """每天常规窗口之外复核暂估和未初始化的旧日报。原有失败的重试次数与版本保持不变。"""
    with db.cursor() as cur:
        for sid,_,a in accounts(cur):
            if not supported(a):
                continue
            cur.execute("""SELECT b.report_date FROM report_business b
                LEFT JOIN report_business_checks h ON h.scope_id=%s AND h.report_date=b.report_date
                WHERE b.shop_id=%s AND b.report_type='daily' AND b.report_date<=%s
                AND (h.scope_id IS NULL OR b.data_status<>'settled' OR h.pending_qty>0 OR h.ads_ready=0)
                ORDER BY b.report_date""",(a.scope,sid,closed_day(a.zone)-10*DAY))
            enqueue(cur,a,[r['report_date'] for r in cur.fetchall()],replace=False)
    db.commit()

