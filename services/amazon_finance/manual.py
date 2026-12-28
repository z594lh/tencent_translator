"""人工定向补采只允许本店订单，不移动全店增量水位。"""
from services.business_reports.calendar import ORDER_STORAGE
from datetime import datetime, timedelta, timezone

from services.mysql_service import get_db_connection
from .accounts import locked_account
from .client import FinanceClient
from .daily_build import rebuild
from .transactions import ingest, OVERLAP


def _targets(cur, a, order_ids, days_to, days_from):
    sql = """SELECT amazon_order_id,purchase_date FROM amazon_orders
             WHERE shop_id=%s AND marketplace_id=%s"""
    args = (a.id, a.market)
    if order_ids is not None:
        if not isinstance(order_ids, list) or not order_ids or not all(
                isinstance(x, str) and x.strip() for x in order_ids):
            raise ValueError('请提供有效的订单编号列表')
        ids = {x.strip() for x in order_ids}
        cur.execute(sql+' AND amazon_order_id IN %s', (*args, tuple(ids)))
        rows = cur.fetchall()
        if {r['amazon_order_id'] for r in rows} != ids:
            raise ValueError('订单不存在或不属于当前店铺站点')
        return rows
    if not 0 <= days_to < days_from <= 365:
        raise ValueError('订单更新时间范围无效')
    now = datetime.now(ORDER_STORAGE).replace(tzinfo=None)
    cur.execute(sql+' AND last_update_date BETWEEN %s AND %s',
                (*args, now-timedelta(days=days_from), now-timedelta(days=days_to)))
    return cur.fetchall()


def sync_orders(shop_id, days_to=3, days_from=7, order_ids=None):
    db = get_db_connection()
    try:
        with db.cursor() as cur, locked_account(db, cur, shop_id) as a:
            targets = _targets(cur, a, order_ids, days_to, days_from)
            db.commit()
            errors = []
            found = 0
            if targets:
                client = FinanceClient(a)
                end = datetime.utcnow().replace(microsecond=0)-timedelta(minutes=6)
                for row in targets:
                    order = row['amazon_order_id']
                    try:
                        start = row['purchase_date'].replace(tzinfo=ORDER_STORAGE).astimezone(
                            timezone.utc).replace(tzinfo=None)-timedelta(days=1)
                        count = 0
                        while start < end:
                            stop = min(end, start+timedelta(days=179))
                            count += ingest(cur, a, client, start, stop, order_id=order)
                            if stop == end:
                                break
                            start = stop-OVERLAP
                        db.commit()
                        found += int(count>0)
                    except Exception as exc:
                        db.rollback()
                        errors.append(dict(order_id=order, error=type(exc).__name__))
                rebuild(db, cur, a)
                db.commit()
            return dict(total_orders=len(targets), success=len(targets)-len(errors),
                        with_transactions=found, failed=len(errors), errors=errors)
    finally:
        db.close()

