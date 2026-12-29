"""成交价的范围、不可变快照与来源审计；连接和事务由调用方管理。"""
import hashlib
import json
from datetime import datetime, timedelta, timezone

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


def snapshot_record(cur, account, at, *, ready_only=False):
    """读取指定店铺范围内的最新采集记录；由调用方决定如何使用陈旧资料。"""
    ready_filter = " AND status='ready'" if ready_only else ''
    cur.execute(f'''SELECT id,captured_at,status,payload_json,error_code FROM amazon_selling_price_snapshots
        WHERE shop_id=%s AND marketplace_id=%s AND credential_group_id=%s AND region=%s
        AND captured_at<=%s{ready_filter} ORDER BY captured_at DESC,id DESC LIMIT 1''',
        (*account, at.astimezone(timezone.utc).replace(tzinfo=None)))
    return cur.fetchone()


def first_ready_snapshot(cur, account):
    """没有下单时快照时，使用离采集开始最近的完整版本作为暂估依据。"""
    cur.execute('''SELECT id,captured_at,payload_json FROM amazon_selling_price_snapshots
        WHERE shop_id=%s AND marketplace_id=%s AND credential_group_id=%s AND region=%s
        AND status='ready' AND captured_at<=UTC_TIMESTAMP(6) ORDER BY captured_at,id LIMIT 1''', account)
    row = cur.fetchone()
    if row:
        load_payload(row)
    return row


def next_ready_snapshot(cur, account, at):
    """只取下单后四小时内最早的完整版本，用于核对失败前后的报价。"""
    cur.execute("""SELECT id,captured_at,payload_json FROM amazon_selling_price_snapshots
        WHERE shop_id=%s AND marketplace_id=%s AND credential_group_id=%s AND region=%s
        AND status='ready' AND captured_at>%s AND captured_at<=%s AND captured_at<=UTC_TIMESTAMP(6)
        ORDER BY captured_at,id LIMIT 1""",
        (*account, at.replace(tzinfo=None), (at + MAX_SNAPSHOT_AGE).replace(tzinfo=None)))
    row = cur.fetchone()
    if row:
        load_payload(row)
    return row


def load_payload(row):
    if 'payload' not in row:
        try:
            payload = json.loads(row.pop('payload_json'))
        except (ValueError, TypeError):
            payload = None
        if not isinstance(payload, dict):
            row['payload_error'] = 'invalid_price_snapshot'
            payload = {}
        row['payload'] = payload
    return row


def listing_offer(cur, account, sku, asin):
    """仅取本店同站点、同 SKU 和 ASIN 的 Listing 报价属性。"""
    cur.execute("""SELECT attributes_json,sync_time FROM amazon_listings
        WHERE shop_id=%s AND marketplace_id=%s AND BINARY sku=BINARY %s AND BINARY asin=BINARY %s
        AND is_deleted=0 LIMIT 2""", (*account[:2], sku, asin))
    rows = cur.fetchall()
    if len(rows) != 1:
        return None
    row = rows[0]
    try:
        attributes = json.loads(row['attributes_json'] or '{}')
    except (ValueError, TypeError):
        return None
    offers = attributes.get('purchasable_offer') if isinstance(attributes, dict) else None
    if not isinstance(offers, list) or any(not isinstance(offer, dict) for offer in offers):
        return None
    offers = [offer for offer in offers if offer.get('marketplace_id', account[1]) == account[1]]
    return {'products': [{'sku': sku, 'asin': asin, 'offers': offers}]}, row['sync_time']


def snapshot_is_fresh(row, at):
    started_at = instant(row['payload'].get('started_at'))
    captured_at = row['captured_at'].replace(tzinfo=timezone.utc)
    return at - min(started_at or captured_at, captured_at) <= MAX_SNAPSHOT_AGE


def snapshot(cur, account, at):
    row = snapshot_record(cur, account, at)
    if not row:
        return None, 'price_snapshot_unavailable'
    if row['status'] != 'ready':
        return row, 'price_sync_failed'
    if at - row['captured_at'].replace(tzinfo=timezone.utc) > MAX_SNAPSHOT_AGE:
        return row, 'price_snapshot_stale'
    load_payload(row)
    if row.get('payload_error'):
        return row, row['payload_error']
    if not snapshot_is_fresh(row, at):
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
