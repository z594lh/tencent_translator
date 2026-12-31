"""经营和广告报表的只读范围、自然周期、分页及比率。"""
from calendar import monthrange
from datetime import timedelta
from decimal import Decimal

from core.time import parse_date
from core.validation import DomainError, positive_id
from services.amazon_finance.accounts import accounts
from services.permissions.shop_scope import current
from . import calendar
from .filters import _parse_pagination

DAY = timedelta(days=1)
PERIODS = {
    'daily': 'r.report_date',
    'weekly': 'DATE_SUB(r.report_date, INTERVAL WEEKDAY(r.report_date) DAY)',
    'monthly': 'DATE_SUB(r.report_date, INTERVAL (DAYOFMONTH(r.report_date)-1) DAY)',
}


def ratio(n, d):
    return Decimal(n) / Decimal(d) if d and d > 0 else None


def date_range(args):
    start, end = (parse_date(args.get(k)) for k in ('start_date', 'end_date'))
    if end < start or (end-start).days > 730:
        raise DomainError('请选择不超过 731 天的有效日期区间')
    return start, end


def shop_ids(args):
    raw = args.get('shop_id')
    if not raw or raw == 'all':
        return ()
    ids = tuple(dict.fromkeys(positive_id(i, '店铺') for i in raw.split(',')))
    for sid in ids:
        current().require(sid)
    return ids


def scope(cur, args, *, ads=False, selected=()):
    enabled, skipped = {}, []
    for sid, name, a in accounts(cur):
        if selected and sid not in selected:
            continue
        if not a or (not ads and not calendar.supported(a)):
            skipped.append(name)
        else:
            enabled[sid] = a
    currencies = sorted({a.currency for a in enabled.values()})
    code = args.get('currency') or ('USD' if 'USD' in currencies else next(iter(currencies), None))
    if code and code not in currencies:
        raise DomainError('币种不可用，请刷新报表')
    stores = {sid: a for sid, a in enabled.items() if a.currency == code}
    return stores, dict(currency=code, currencies=currencies, skipped=skipped,
                        store_count=len(stores), admin=current().admin)


def store(a):
    return dict(shop_id=a.id, shop_name=a.name, marketplace_id=a.market, zone=a.zone.key)


def require_store(stores, args):
    sid = positive_id(args.get('shop_id'), '店铺')
    current().require(sid)
    if sid not in stores:
        raise DomainError('店铺不在当前统计范围', 403)
    return stores[sid]


def page(items, args):
    number, size = _parse_pagination(args)
    return dict(list=items[(number-1)*size:number*size], total=len(items), page=number, page_size=size)


def intervals(start, end, kind):
    if kind not in PERIODS:
        raise DomainError('报表周期无效')
    while start <= end:
        left = start
        if kind == 'weekly':
            left -= start.weekday()*DAY
            right = left + 6*DAY
        elif kind == 'monthly':
            left = start.replace(day=1)
            right = start.replace(day=monthrange(start.year, start.month)[1])
        else:
            right = start
        yield left, start, min(end, right)
        if right >= end:
            break
        start = right + DAY


def summary(cur, stores, args, fields, compute, read, *, sku_counts=None):
    """每周期按店读取加总项。缺报只记录覆盖度，不制造订单和金额。"""
    kind = args.get('type', 'daily')
    start, end = date_range(args)
    spans = list(intervals(start, end, kind))
    detail = args.get('level') == 'shop'
    if detail and len(spans) != 1:
        raise DomainError('展开时只能指定一个周期')
    if not stores:
        return dict(**page([], args), trend=[], summary=None)
    result = page(list(stores), args) if detail else None
    if detail:
        stores = {sid: stores[sid] for sid in result['list']}
        if not stores:
            return result
    by_period = {}
    for row in read(cur, tuple(stores), start, end, PERIODS[kind]):
        bucket = by_period.setdefault(row['period_start'], {})
        bucket[row['shop_id']] = row
    counts = {}
    if sku_counts and kind!='daily':
        counts = sku_counts(cur, stores, start, end, PERIODS[kind], by_period, spans)
    for key, group in by_period.items():
        if sku_counts and kind=='daily':
            for sid,row in group.items():
                counts[key,sid] = row['sku_count']

    def combine(rows, days, shops):
        present = sum(r['days'] for r in rows)
        result = dict(expected=days*shops, days=present, stores=len(rows),
                      complete=sum(r['days'] == days for r in rows),
                      partial=sum(r.get('partial', 0) or 0 for r in rows))
        if present:
            result.update({key: sum(r[key] or 0 for r in rows) for key in fields})
            compute(result)
        return result

    periods, total_rows = [], []
    for key, first, last in spans:
        days = (last-first).days+1
        meta = dict(start=first.isoformat(), end=last.isoformat())
        group = by_period.get(key, {})
        if detail:
            for sid, a in stores.items():
                row = group.get(sid)
                data = combine([row] if row else [], days, 1)
                if row and sku_counts:
                    data['sku_count'] = counts.get((key, sid), 0)
                periods.append({**meta, **store(a), **data, 'report_date':meta['start']})
            return {**result,'list':periods}
        data = combine(group.values(), days, len(stores))
        if group and sku_counts:
            data['sku_count'] = sum(counts.get((key, sid), 0) for sid in group)
        periods.append({**meta, **data})
        total_rows.extend(group.values())
    overall = combine(total_rows, (end-start).days+1, len(stores))
    overall.pop('complete')
    overall.pop('stores')
    return dict(**page(periods[::-1], args), trend=periods, summary=overall)
