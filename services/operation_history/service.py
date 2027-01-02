"""SKU 运营时间线。日期计数和详情使用同一批次匹配规则，广告与 Listing 合并后再分页。"""
from collections import Counter, defaultdict
from datetime import datetime, timedelta

from core.database import transaction
from core.time import day_bounds
from core.validation import DomainError, positive_id
from services.advertising.history.service import history_item
from services.business_reports import periods
from services.permissions.shop_scope import current
from . import association, repository

PAGE_SIZE = 20


def _ms(utc):
    return (utc - datetime(1970, 1, 1)) // timedelta(milliseconds=1)


def _listing(r, store):
    origin = 'human' if r['origin'] != 'AI' else (
        'approved' if r['confirmed'] not in (None, '', '0', 'null') else 'daily')
    return dict(kind='listing', id=str(r['id']), timestamp=_ms(r['requested_at']),
                day=str(store.local(r['requested_at']).date()), origin=origin,
                operator_name=r['actor_name'], actor=r['actor_user_id'],
                operation_type=r['operation_type'], change_summary=r['change_summary'],
                write_status=r['write_status'], verification_status=r['verification_status'])


def _ad(r):
    return dict(kind='ads', id=str(r['id']), timestamp=r['event_time_ms'], day=r['day'],
                campaign=r['campaign'], evidence=r['evidence'], shared=r['shared'],
                operator_name=r['operator_name'], actor=r['operator_id'] if r['source'] == 'ERP' else 'platform')


def _counts(events):
    counts = Counter(x['kind'] for x in events)
    return dict(listing=counts['listing'], ads=counts['ads'],
                uncertain=sum(x.get('evidence') == 'current' for x in events),
                rejected=sum(x['write_status'] == 'rejected' for x in events if x['kind'] == 'listing'))


def query(args):
    if hasattr(args, 'getlist') and any(len(args.getlist(k)) != 1 for k in args):
        raise DomainError('查询条件不能重复')
    sid = positive_id(args.get('shop_id'), '店铺')
    current().require(sid)
    sku = args.get('sku')
    if not sku or not sku.strip() or len(sku) > 255:
        raise DomainError('SKU 无效')
    start, end = periods.date_range(args)
    view, kind = args.get('view', 'timeline'), args.get('kind', 'all')
    if view not in ('counts', 'timeline') or kind not in ('all', 'listing', 'ads'):
        raise DomainError('历史筛选项无效')
    # 每日数据原接口允许起止日相差 90 天，含首尾共 91 个日期。计数覆盖原表的全部行。
    limit = 91 if view == 'counts' else 90
    if (end - start).days >= limit or end.year >= 9999 or start.year < 1970:
        raise DomainError(f'请选择不超过 {limit} 天的日期范围')
    page = positive_id(args.get('page', 1), '页码')
    with transaction() as cur:
        stores, _ = periods.scope(cur, {}, selected=(sid,))
        store = periods.require_store(stores, args)
        if args.get('marketplace_id') != store.market:
            raise DomainError('店铺站点已变化，请刷新报表', 409)
        lo = day_bounds(start, store.zone.key)[0]
        hi = day_bounds(end, store.zone.key)[1]
        profile = repository.active_profile(cur, store)
        events = [_listing(r, store) for r in repository.listings(cur, store, sku, lo, hi)]
        if profile:
            events.extend(_ad(r) for r in association.related(cur, store, profile, sku, start, end, _ms(lo), _ms(hi)))
        result = dict(**periods.store(store), sku=sku, ads_available=bool(profile))
        if view == 'counts':
            days = defaultdict(list)
            for event in events:
                days[event['day']].append(event)
            return dict(result, days={day: _counts(rows) for day, rows in days.items()})
        actors = {}
        for e in events:
            actor = str(e['actor'] or 'unknown')
            e['actor'] = actor
            actors[actor] = '平台记录' if actor == 'platform' else e['operator_name'] or '未知操作人'
        actor = args.get('actor')
        if actor:
            events = [e for e in events if e['actor'] == actor]
        counts = _counts(events)
        selected = [e for e in events if kind in ('all', e['kind'])]
        selected.sort(key=lambda e: (e['timestamp'], e['kind'], int(e['id'])), reverse=True)
        page = min(page, max(1, (len(selected) + PAGE_SIZE - 1) // PAGE_SIZE))
        rows = selected[(page - 1) * PAGE_SIZE:page * PAGE_SIZE]
        ids = [e['id'] for e in rows if e['kind'] == 'ads']
        details = {str(r['id']): history_item(r, store.zone.key, operations=True)
                   for r in repository.ad_page(cur, store, profile, ids)}
        for row in rows:
            if row['kind'] == 'ads':
                row.update(details[row['id']])
        return dict(result, actors=actors, counts=counts, total=len(selected), page=page, list=rows)
