"""独立同步批次、账户互斥和安全进度。连接仅持有会话锁，不跨网络等待业务事务。"""
from contextlib import contextmanager
from datetime import timedelta
from core.database import get_db_connection, transaction
from services.business_reports.calendar import ORDER_STORAGE
from .repository import check_binding


class Busy(Exception):
    pass


@contextmanager
def lock(sid):
    db = get_db_connection()
    try:
        db.autocommit(True)
        with db.cursor() as cur:
            cur.execute('SELECT GET_LOCK(%s,0) acquired',('erp_orders_'+str(sid),))
            if not cur.fetchone()['acquired']:
                raise Busy()
        yield
    finally:
        db.close()


def start(a, mode, oid, since, until):
    with transaction(write=True) as cur:
        checkpoint = check_binding(cur,a,bind=True)
        if mode=='recent':
            if checkpoint:
                since = checkpoint-timedelta(minutes=10)
            else:
                # 首个窗口若在分页中中断，不能拿已经导入的部分订单反推新起点。
                cur.execute("""SELECT from_utc FROM amazon_order_sync_runs
                    WHERE scope_id=%s AND mode='recent' ORDER BY id LIMIT 1""",(a.scope,))
                interrupted = cur.fetchone()
                if interrupted:
                    since = interrupted['from_utc']
                else:
                    cur.execute("""SELECT MAX(last_update_date) latest FROM amazon_orders
                        WHERE shop_id=%s AND marketplace_id=%s""",(a.id,a.market))
                    latest = cur.fetchone()['latest']
                    if latest:
                        since = min(since,latest-ORDER_STORAGE.utcoffset(None)-timedelta(minutes=10))
                    else:
                        since = until-timedelta(days=30)
        if since and since>=until:
            raise ValueError('时间窗口异常')
        cur.execute("""UPDATE amazon_order_sync_runs SET status='failed',finished_at=UTC_TIMESTAMP()
            WHERE scope_id=%s AND status='running'""",(a.scope,))
        cur.execute("""INSERT INTO amazon_order_sync_runs
            (scope_id,mode,amazon_order_id,from_utc,to_utc,started_at,status)
            VALUES (%s,%s,%s,%s,%s,UTC_TIMESTAMP(),'running')""",(a.scope,mode,oid,since,until))
        return cur.lastrowid,since


def advance(a, until):
    with transaction(write=True) as cur:
        check_binding(cur,a)
        cur.execute("""UPDATE amazon_order_sync_checkpoints SET synced_until=%s
            WHERE shop_id=%s AND scope_id=%s AND (synced_until IS NULL OR synced_until<%s)""",
            (until,a.id,a.scope,until))


def due(a):
    with transaction() as cur:
        cur.execute("""SELECT amazon_order_id FROM amazon_order_sync_pending
            WHERE scope_id=%s AND retry_at<=UTC_TIMESTAMP() ORDER BY retry_at,amazon_order_id LIMIT 20""",(a.scope,))
        return [r['amazon_order_id'] for r in cur.fetchall()]


def finish(run_id, result):
    with transaction(write=True) as cur:
        cur.execute("""UPDATE amazon_order_sync_runs SET finished_at=UTC_TIMESTAMP(),status=%s,
            fetched=%s,saved=%s,failed=%s WHERE id=%s""",
            (result['state'],result['total_fetched'],result['synced_count'],result['failed'],run_id))
