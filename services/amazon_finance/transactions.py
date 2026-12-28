"""流水采集窗口。调用方在同一事务提交交易、派生数据及完成水位。"""
from datetime import timedelta
from hashlib import sha256
import json

from .ledger import store, transaction_market
from .orders.fees import refresh_rates
from .queries import BUCKET

DAY = timedelta(days=1)
OVERLAP = timedelta(seconds=1)


def ingest(cur, a, client, start, stop, order_id=None):
    batch, seen, skus = [], {}, set()

    def flush():
        if store(cur, a, batch, 'api', rate_skus=skus)[1]:
            raise ValueError('卖家或站点待核对')
        batch.clear()

    for tx in client.transactions(start, stop, order_id=order_id):
        market = transaction_market(a, tx)
        if not market:
            raise ValueError('交易卖家或站点不明确')
        if a.market != market:
            continue
        if order_id:
            orders = {r.get('relatedIdentifierValue') for r in tx.get('relatedIdentifiers') or []
                      if r.get('relatedIdentifierName') == 'ORDER_ID'}
            if orders != {order_id}:
                raise ValueError('补采返回了其他订单')
        key = tx['transactionId']
        digest = sha256(json.dumps(tx, sort_keys=True, ensure_ascii=False).encode()).digest()
        if key in seen:
            if seen[key] != digest:
                raise ValueError('分页内同一交易有冲突，请重新同步')
            continue
        seen[key] = digest
        batch.append(tx)
        if len(batch) >= 200:
            flush()
    if batch:
        flush()
    refresh_rates(cur, a, skus)
    return len(seen)


def checkpoint(cur,a,name,start=None,end=None,issue=None):
    cur.execute("""INSERT INTO amazon_finance_progress
        (scope_id,component,updated_at,covered_from,covered_to,issue) VALUES (%s,%s,UTC_TIMESTAMP(),%s,%s,%s)
        ON DUPLICATE KEY UPDATE updated_at=VALUES(updated_at),covered_from=VALUES(covered_from),
        covered_to=VALUES(covered_to),issue=VALUES(issue)""",(a.scope,name,start,end,issue))


def progress(cur,a,name):
    cur.execute('SELECT * FROM amazon_finance_progress WHERE scope_id=%s AND component=%s',(a.scope,name))
    return cur.fetchone() or {}


def incremental(db, cur, a, client, first, end, backfill):
    state = progress(cur, a, 'events')
    previous = state.get('covered_to')
    recent = progress(cur, a, 'recent').get('updated_at')
    # 至少每天完整复核近 30 天，平时只重叠 4 天。停机超过窗口时接上次成功位置。
    wide = not recent or a.local(recent).date() < a.local(end).date()
    if backfill or not previous:
        start = initial = first
    else:
        start = min(previous, end-(30 if wide else 4)*DAY)-OVERLAP
        initial = min(start, state.get('covered_from') or start)
    while start < end:
        stop = min(start+31*DAY, end)
        count = ingest(cur, a, client, start, stop)
        print(f'店铺 {a.id} UTC {start} 至 {stop} 收到 {count} 笔不同交易',flush=True)
        checkpoint(cur, a, 'events', initial, stop, '历史同步尚未完成' if stop<end else None)
        if stop == end:
            if wide or backfill or not previous:
                checkpoint(cur, a, 'recent', end-30*DAY, end)
            break
        db.commit()
        start = stop-OVERLAP


def review_pending(cur, a, client, end):
    """轮转核对超过常规窗口仍未匹配释放的暂缓交易，避免单笔久悬占满复查范围。"""
    state = progress(cur, a, 'pending_review')
    if state.get('updated_at') and a.local(state['updated_at']).date() >= a.local(end).date():
        return
    cutoff = end-30*DAY
    cur.execute("""SELECT MIN(posted_at) first_day, MIN(IF(posted_at>=%s,posted_at,NULL)) following
        FROM amazon_finance_events e WHERE scope_id=%s AND posted_at<%s
        AND e.status IN ('DEFERRED','DEFERRED_RELEASED') AND ("""+BUCKET+""")<>'linked'""",
        (state.get('covered_to'), a.scope, cutoff))
    row = cur.fetchone()
    first = row['following'] or row['first_day']
    start = stop = None
    if first:
        start, stop = first-OVERLAP, min(first+30*DAY, cutoff)
        ingest(cur, a, client, start, stop)
    checkpoint(cur, a, 'pending_review', start, stop)


def review_history(cur, a, client, end):
    """每周复核近 180 天中未被近月覆盖的部分。每次任务至多处理一段，失败保留上次位置。"""
    state = progress(cur, a, 'history_review')
    start = state.get('covered_from')
    cursor = state.get('covered_to')
    if not start or not cursor or cursor >= start+150*DAY:
        if state.get('updated_at') and (a.local(end).date()-a.local(state['updated_at']).date()).days < 7:
            return
        start = cursor = end-180*DAY
    stop = min(cursor+30*DAY, start+150*DAY)
    ingest(cur, a, client, cursor-OVERLAP, stop)
    checkpoint(cur, a, 'history_review', start, stop)

