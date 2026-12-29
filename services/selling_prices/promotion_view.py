"""Listing促销浏览：投影本地完整版本，保留快照时间与失败状态。"""
import json
from datetime import datetime, timezone

from pymysql import MySQLError
from core.database import get_db_connection
from . import repository as repo
from .resolver import instant, matches_product


def _fields(source, *names):
    source = source or {}
    return {key: source[key] for key in names if key in source}


def _selection(selection):
    selection = selection or {}
    details = selection.get('selectionDetails') or {}
    rules = details.get('rules') or {}
    return {
        'type': selection.get('type'),
        'items': [_fields(item, 'asin', 'sku', 'benefit', 'budget') for item in details.get('items') or []],
        'excluded_items': [_fields(item, 'asin', 'sku') for item in rules.get('excludedItems') or []],
    }


def _applies(selection, sku, asin):
    if selection['type'] == 'CATALOG':
        return not any(matches_product(item, sku, asin) for item in selection['excluded_items'])
    if selection['type'] == 'ITEMS':
        return any(matches_product(item, sku, asin) for item in selection['items'])
    return False


def _matches(row, product):
    return any(_applies(selection, product['sku'], product['asin'])
               for selection in (row['selection'], row['requirements']['selection']))


def _project(promotion, market):
    if promotion.get('marketplaceId') != market:
        return None
    selection = _selection(promotion.get('selection'))
    requirements = promotion.get('purchaseRequirements') or {}
    qualifying = _selection(requirements.get('selection'))
    issues = list(promotion.get('issues') or [])
    for part in (promotion.get('selection'), requirements.get('selection')):
        details = (part or {}).get('selectionDetails') or {}
        issues.extend(details.get('issues') or [])
    return {
        **_fields(promotion, 'promotionId', 'promotionTitle', 'promotionType', 'status', 'budget', 'benefit', 'couponType'),
        'schedule': _fields(promotion.get('schedule'), 'startDate', 'endDate'),
        'segments': ([_fields(segment, 'segmentType', 'segmentId') for segment in promotion['customerSegments']]
                     if isinstance(promotion.get('customerSegments'), list) else None),
        'selection': selection,
        'requirements': {
            'selection': qualifying,
            'condition': _fields(requirements.get('condition'), 'quantityThreshold', 'amountThreshold'),
            'has_claim_code': bool(requirements.get('claimCode')),
        },
        'issues': [_fields(issue, 'code', 'message', 'severity', 'identifier') for issue in issues],
    }


def _in_utc(value):
    return value.replace(tzinfo=timezone.utc).isoformat() if value else None


def _snapshot_rows(cur, account, at, *, source=None):
    latest = repo.snapshot_record(cur, account, at)
    last_success = latest
    if latest and latest['status'] != 'ready':
        last_success = repo.snapshot_record(cur, account, at, ready_only=True)
    captured = last_success['captured_at'] if last_success else None
    if latest and latest['status'] != 'ready':
        state = 'failed'
    elif captured is None:
        state = 'not_synced'
    else:
        state = 'stale' if at - captured.replace(tzinfo=timezone.utc) > repo.MAX_SNAPSHOT_AGE else 'ready'

    rows = []
    if last_success:
        data = json.loads(last_success['payload_json'])
        if source is not None and state in ('stale', 'failed'):
            # 旧活动只能配同一份快照中的报价。重复身份不取任意一条。
            for item in data.get('products') or []:
                key = (item.get('sku'), item.get('asin'))
                source['offers'][key] = None if key in source['offers'] else item.get('offers')
        for promotion in data['promotions']:
            row = _project(promotion, account[1])
            if row:
                rows.append(row)
                if source is not None:
                    source['promotions'].append(promotion)
    return {'state': state, 'snapshot_at': _in_utc(captured),
            'last_attempt_at': _in_utc(latest['captured_at']) if latest else None, 'rows': rows}


def attach_summaries(cur, shop_id, listings, *, at=None, pricing=None):
    """一页共用同一快照，只附加标签所需数据，点击时才查询活动详情。"""
    if not listings:
        return
    at = at or datetime.now(timezone.utc)
    try:
        account = repo.scope(cur, shop_id)
    except ValueError:
        return
    source = {'promotions': [], 'offers': {}} if pricing is not None else None
    try:
        data = _snapshot_rows(cur, account, at, source=source)
    except MySQLError as exc:
        # 列表可先于促销快照表发布，缺表时仍正常显示商品。
        if exc.args and exc.args[0] == 1146:
            return
        raise
    available = []
    for index, row in enumerate(data['rows']):
        end = instant(row['schedule'].get('endDate'))
        if row.get('status') in ('RUNNING', 'UPCOMING') and (end is None or at < end):
            available.append((index, row))
    for listing in listings:
        if listing['marketplace_id'] != account[1]:
            continue
        indices = [index for index, row in available if _matches(row, listing)]
        matches = [data['rows'][index] for index in indices]
        if pricing is not None:
            listing['activity_sync_state'] = data['state']
            listing['activity_snapshot_at'] = data['snapshot_at']
            listing['activity_attempt_at'] = data['last_attempt_at']
            if matches:
                key = (listing['sku'], listing['asin'])
                pricing[listing['id']] = ([source['promotions'][index] for index in indices],
                                          source['offers'].get(key))
        if matches:
            listing['promotion_summary'] = {
                'count': len(matches),
                'types': sorted({row['promotionType'] for row in matches if row.get('promotionType')}),
                'previous_snapshot': data['state'] in ('failed', 'stale'),
                'upcoming_only': all(row['status'] == 'UPCOMING' for row in matches),
            }


def read(shop_id, sku=None):
    """页面可查看上次成功资料，价格服务仍沿用原有新鲜度校验。"""
    at = datetime.now(timezone.utc)
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            account = repo.scope(cur, shop_id)
            market = account[1]
            cur.execute('SELECT shop_name FROM amazon_shops WHERE id=%s', (shop_id,))
            shop_name = cur.fetchone()['shop_name']
            product = None
            if sku:
                cur.execute('''SELECT sku,asin,item_name FROM amazon_listings WHERE shop_id=%s AND marketplace_id=%s
                    AND BINARY sku=BINARY %s AND is_deleted=0 LIMIT 1''', (shop_id, market, sku))
                product = cur.fetchone()
                if not product:
                    raise LookupError('所选店铺下没有该 Listing')
            data = _snapshot_rows(cur, account, at)
            if product:
                data['rows'] = [row for row in data['rows'] if _matches(row, product)]
            earliest = datetime.min.replace(tzinfo=timezone.utc)
            data['rows'].sort(key=lambda row: instant(row['schedule'].get('startDate')) or earliest, reverse=True)
            return {'shop_id': shop_id, 'shop_name': shop_name, 'marketplace_id': market, 'product': product, **data}
    finally:
        conn.close()
