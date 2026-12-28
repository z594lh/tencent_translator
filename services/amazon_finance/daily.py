"""店铺财务日表的读取、校验和失效。原始流水是唯一核算依据。"""
from collections import defaultdict
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal

from pymysql.err import ProgrammingError

REVISION = 1
AMOUNTS = ('income','expenses','earnings','fees','other')
BUCKETS = ('booked','linked','pending','cash','unknown')
DAY = timedelta(days=1)


class InconsistentLedger(ValueError):
    """只包含可公开的账本核对错误，不包含交易详情。"""


def midnight(account,day):
    return datetime.combine(day,time.min,account.zone).astimezone(timezone.utc).replace(tzinfo=None)


def dates(first,last):
    return (first+timedelta(days=i) for i in range((last-first).days+1))


def local_bounds(account,row):
    return account.local(row['first_at']).date(),account.local(row['last_at']).date()


def invalidate(cur,account,changes):
    """与流水同事务删除失效日期。缺行本身就是持久待办，失败或进程中断后可再次发现。"""
    days = defaultdict(set)
    related = set()
    for txid,posted,currency,deferred,release in changes:
        days[currency].add(account.local(posted).date())
        related.update(x for x in (txid,deferred,release) if x)
    if not related:
        return
    # 查旧、新关联的两端以及引用相同暂缓单的其他放款，不能限制为本次拉取窗口。
    for column in ('transaction_id','deferred_id','release_id'):
        cur.execute(f"""SELECT posted_at,currency FROM amazon_finance_events
            WHERE scope_id=%s AND {column} IN %s""",(account.scope,tuple(related)))
        for row in cur.fetchall():
            days[row['currency']].add(account.local(row['posted_at']).date())
    for currency,affected in days.items():
        remove(cur,account.scope,currency,affected)


def remove(cur,scope,currency,days):
    for table in ('amazon_finance_daily_categories','amazon_finance_daily'):
        cur.execute(f'DELETE FROM {table} WHERE scope_id=%s AND currency=%s AND business_day IN %s',
                    (scope,currency,tuple(days)))


def empty_day(day):
    return dict(business_day=day,unmatched=0,untyped=0,category_count=0,**dict.fromkeys(BUCKETS,0))


def add_amounts(item,row):
    for key in AMOUNTS:
        if row.get(key) is not None:
            item[key] = item.get(key,0)+row[key]


def totals(rows):
    result = dict.fromkeys((*AMOUNTS,'booked'),0)
    for row in rows:
        add_amounts(result,row)
        result['booked'] += row['booked']
    return result


def balanced(header,items):
    if header['category_count']!=len(items):
        return False
    actual = totals(items)
    return (actual==totals([header]) and actual['income']+actual['expenses']==
            actual['earnings']+actual['fees']+actual['other'])


def read(cur,p):
    """只用索引取原币首末交易时间，要求区间内每天（含零交易日）都有完整结果。"""
    cur.execute("""SELECT MIN(posted_at) first_at,MAX(posted_at) last_at
        FROM amazon_finance_events WHERE scope_id=%s AND currency=%s""",p.params[:2])
    bounds = cur.fetchone()
    if not bounds['first_at']:
        return [],[]
    first,last = local_bounds(p.account,bounds)
    left,right = p.account.local(p.start).date(),p.account.local(p.end).date()
    if midnight(p.account,left)!=p.start or midnight(p.account,right)!=p.end:
        return None
    first,last = max(first,left),min(last,right-DAY)
    if last<first:
        return [],[]
    where = ' WHERE scope_id=%s AND currency=%s AND basis=%s AND business_day BETWEEN %s AND %s'
    params = (*p.params[:2],p.basis,first,last)
    try:
        cur.execute("""SELECT business_day,income,expenses,earnings,fees,other,booked,linked,pending,
            cash,unknown,untyped,unmatched,category_count FROM amazon_finance_daily"""+
            where+' AND revision=%s AND zone_name=%s',params+(REVISION,p.account.zone.key))
        days = cur.fetchall()
        if len(days)!=(last-first).days+1:
            return None
        cur.execute("""SELECT category,SUM(income) income,SUM(expenses) expenses,
            SUM(earnings) earnings,SUM(fees) fees,SUM(other) other,SUM(booked) booked,
            COUNT(*) n FROM amazon_finance_daily_categories"""+where+' GROUP BY category',params)
        categories = cur.fetchall()
    except ProgrammingError as exc:
        if exc.args[0]==1146:  # 滚动部署尚未建表时仍可读原账本
            return None
        raise
    if (any((x['income'] or 0)+(x['expenses'] or 0)!=
            (x['earnings'] or 0)+(x['fees'] or 0)+(x['other'] or 0) for x in days)
            or sum(x['category_count'] for x in days)!=sum(x['n'] for x in categories)
            or totals(days)!=totals(categories)):
        return None
    return days,categories


def present(days,categories,typed):
    """原始核算与预汇总共用返回结构。只归并有入账行的日期，保留未入账状态计数。"""
    def item(name,row):
        values = {key:row.get(key) if row.get(key) is not None else 0 for key in AMOUNTS}
        return dict(name=name,count=int(row['booked']),net=values['income']+values['expenses'],**values)

    counts = defaultdict(int)
    months,by_category,by_day = {},{},[]
    for row in days:
        for key in BUCKETS:
            if row[key]:
                counts[key]+=row[key]
        if row['booked']:
            name = row['business_day'].isoformat()
            by_day.append(item(name,row))
            month = months.setdefault(name[:7],dict(booked=0))
            add_amounts(month,row)
            month['booked']+=row['booked']
    for row in categories:
        category = by_category.setdefault(row['category'],dict(booked=0))
        add_amounts(category,row)
        category['booked']+=int(row['booked'])
    total = totals(days)
    result = dict(income=Decimal(total['income']),expenses=Decimal(total['expenses']),
                  net=Decimal(total['income']+total['expenses']),counts=dict(counts),
                  sections={k:total[k] for k in ('earnings','fees','other')},
                  unmatched=sum(x['unmatched'] for x in days),
                  months=[item(k,months[k]) for k in sorted(months,reverse=True)],
                  days=sorted(by_day,key=lambda x:x['name']),
                  categories=sorted((item(k,r) for k,r in by_category.items()),key=lambda x:(-abs(x['net']),x['name'])))
    if typed:
        result['untyped'] = sum(x['untyped'] for x in days)
    return result
