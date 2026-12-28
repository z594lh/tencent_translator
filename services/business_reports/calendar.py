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


def overview(cur, shop_id=None):
    result = []
    now = datetime.now(timezone.utc)
    for sid,name,a in accounts(cur):
        if shop_id and sid!=shop_id:
            continue
        if not supported(a):
            result.append(dict(shop_id=sid,name=name,unsupported=True))
            continue
        cutoff = closed_day(a.zone,now)
        cur.execute("""SELECT MAX(report_date) latest FROM report_business
            WHERE shop_id=%s AND report_type='daily' AND report_date<=%s""",(sid,cutoff))
        latest = cur.fetchone()['latest']
        cur.execute("""SELECT COUNT(*) n, COALESCE(SUM(attempts>0),0) failures
            FROM amazon_finance_report_queue WHERE scope_id=%s AND report_date<=%s""",(a.scope,cutoff))
        pending = cur.fetchone()
        local = now.astimezone(a.zone)
        close = datetime.combine(cutoff+2*DAY,time.min,a.zone).astimezone(BJ)
        result.append(dict(shop_id=sid,name=name,zone=a.zone.key,local=local.strftime('%Y-%m-%d %H:%M'),
            closed=str(cutoff),latest=str(latest) if latest else None,waiting=pending['n'],
            failures=int(pending['failures']),next_close=close.strftime('%m-%d %H:%M')))
    return result
