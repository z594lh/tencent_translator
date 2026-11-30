"""成交价的范围、不可变快照与来源审计；连接和事务由调用方管理。"""
import hashlib
import json
from datetime import date, datetime, timedelta, timezone

from .resolver import outcome, instant

BUSINESS_ZONE = timezone(timedelta(hours=-7))
MAX_SNAPSHOT_AGE = timedelta(hours=4)


def dumps(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), default=str)


def digest(value):
    return hashlib.sha256(dumps(value).encode()).hexdigest()


def scope(cur, shop_id, marketplace_id=None):
    cur.execute('SELECT id,marketplace_id,credential_group_id,region FROM amazon_shops WHERE id=%s AND status=1', (shop_id,))
    row = cur.fetchone()
    if not row or not row['credential_group_id'] or (marketplace_id and row['marketplace_id'] != marketplace_id):
        raise ValueError('selling_price_scope_mismatch')
    return (row['id'], row['marketplace_id'], row['credential_group_id'], row['region'])


def cutover(cur, account):
    cur.execute('''SELECT MIN(captured_at) AS enabled_at FROM amazon_selling_price_snapshots
        WHERE shop_id=%s AND marketplace_id=%s AND credential_group_id=%s AND region=%s AND status='ready' ''', account)
    enabled = cur.fetchone()['enabled_at']
    # 以首个完整版本后的下一个完整业务日启用，避免用上线后的价格回推当天早先订单。
    return (enabled.replace(tzinfo=timezone.utc).astimezone(BUSINESS_ZONE).date() + timedelta(days=1)) if enabled else None


def enabled_day(cur, account, day):
    if not isinstance(day, date):
        day = date.fromisoformat(day)
    first = cutover(cur, account)
    return first is not None and day >= first


def snapshot_record(cur, account, at, *, ready_only=False):
    """读取指定店铺范围内的最新采集记录；由调用方决定如何使用陈旧资料。"""
    ready_filter = " AND status='ready'" if ready_only else ''
    cur.execute(f'''SELECT id,captured_at,status,payload_json,error_code FROM amazon_selling_price_snapshots
        WHERE shop_id=%s AND marketplace_id=%s AND credential_group_id=%s AND region=%s
        AND captured_at<=%s{ready_filter} ORDER BY captured_at DESC,id DESC LIMIT 1''',
        (*account, at.astimezone(timezone.utc).replace(tzinfo=None)))
    return cur.fetchone()


def snapshot(cur, account, at):
    row = snapshot_record(cur, account, at)
    if not row:
        return None, 'price_snapshot_unavailable'
    if row['status'] != 'ready':
        return row, 'price_sync_failed'
    if at - row['captured_at'].replace(tzinfo=timezone.utc) > MAX_SNAPSHOT_AGE:
        return row, 'price_snapshot_stale'
    row['payload'] = json.loads(row.pop('payload_json'))
    began = instant(row['payload'].get('started_at'))
    if began is not None and at - began > MAX_SNAPSHOT_AGE:
        return row, 'price_snapshot_stale'
    return row, None


def save_snapshot(cur, account, payload, status='ready', error_code=None, captured_at=None):
    cur.execute('''INSERT INTO amazon_selling_price_snapshots
        (shop_id,marketplace_id,credential_group_id,region,captured_at,status,payload_json,content_hash,error_code)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
        (*account, captured_at or datetime.now(timezone.utc).replace(tzinfo=None), status, dumps(payload), digest(payload), error_code))
    return cur.lastrowid


def audit(cur, account, order, item_id, sku, day, result):
    evidence = {'scope':account, 'order':order, 'item':item_id, 'sku':sku, 'day':str(day), 'result':result}
    cur.execute('''INSERT INTO amazon_selling_price_resolutions
        (shop_id,marketplace_id,credential_group_id,region,amazon_order_id,order_item_id,sku,business_date,
         resolved_at,source_hash,status,quantity,currency,unit_price,line_amount,result_json)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON DUPLICATE KEY UPDATE source_hash=VALUES(source_hash)''',
        (*account, order, item_id, sku, day, datetime.now(timezone.utc).replace(tzinfo=None), digest(evidence),
         result['status'], result['quantity'], result['currency'], result['unit_price'], result['line_amount'], dumps(result)))


def missing(quantity, currency, reason, row=None):
    return outcome(quantity, currency, reasons=[reason], evidence={
        'snapshot_id':row['id'] if row else None, 'sync_error_code':row.get('error_code') if row else None,
        'captured_at':row.get('captured_at') if row else None, 'snapshot_max_age_seconds':int(MAX_SNAPSHOT_AGE.total_seconds())})
