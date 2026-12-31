"""订单列固定存储 UTC-7。将站点自然日边界转换成存储时钟，保留原始时间和索引。"""
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo
from services.amazon_finance.accounts import accounts

DAY = timedelta(days=1)
ORDER_STORAGE = timezone(timedelta(hours=-7))
US_ZONE = ZoneInfo('America/Los_Angeles')
BJ = ZoneInfo('Asia/Shanghai')


def as_day(value):
    return date.fromisoformat(str(value))


def purchase_day(stored, zone=US_ZONE):
    return stored.replace(tzinfo=ORDER_STORAGE).astimezone(zone).date()


def bounds(first, last=None, zone=US_ZONE):
    def boundary(day):
        return datetime.combine(day, time.min, zone).astimezone(ORDER_STORAGE).replace(tzinfo=None)
    return boundary(as_day(first)), boundary(as_day(last or first)+DAY)


def closed_day(zone=US_ZONE, now=None):
    return (now or datetime.now(timezone.utc)).astimezone(zone).date()-DAY


def supported(a):
    return bool(a and a.market=='ATVPDKIKX0DER' and a.currency=='USD' and a.zone==US_ZONE)


def overview(cur, shop_id=None, *, stores=None):
    result = []
    now = datetime.now(timezone.utc)
    available = ([(s,a.name,a) for s,a in stores.items()] if stores is not None else
                 [(sid,name,a) for sid,name,a in accounts(cur) if not shop_id or sid==shop_id])
    valid = [a for _,_,a in available if supported(a)]
    cutoff = closed_day(US_ZONE,now)
    if valid:
        cur.execute("""SELECT shop_id,MAX(report_date) latest FROM report_business
            WHERE shop_id IN %s AND report_type='daily' AND report_date<=%s GROUP BY shop_id""",
            (tuple(a.id for a in valid),cutoff))
        dates = {r['shop_id']:r['latest'] for r in cur.fetchall()}
        cur.execute("""SELECT scope_id,COUNT(*) n, SUM(attempts>0) failures
            FROM amazon_finance_report_queue WHERE scope_id IN %s AND report_date<=%s GROUP BY scope_id""",
            (tuple(a.scope for a in valid),cutoff))
        queue = {r['scope_id']:r for r in cur.fetchall()}
    for sid,name,a in available:
        if not supported(a):
            result.append(dict(shop_id=sid,name=name,unsupported=True))
            continue
        latest = dates.get(sid)
        pending = queue.get(a.scope, dict(n=0, failures=0))
        local = now.astimezone(a.zone)
        close = datetime.combine(cutoff+2*DAY,time.min,a.zone).astimezone(BJ)
        result.append(dict(shop_id=sid,name=name,zone=a.zone.key,local=local.strftime('%Y-%m-%d %H:%M'),
            closed=str(cutoff),latest=str(latest) if latest else None,waiting=pending['n'],
            failures=int(pending['failures']),next_close=close.strftime('%m-%d %H:%M')))
    return result
