"""按店铺锁内的本地账本重算缺失日期，不访问平台，不叠加旧汇总。"""
from collections import defaultdict

from . import daily, queries


def missing_windows(cur,account,currency,first,last):
    # 零交易日也写四个口径。未初始化、历史修正、上次中断、规则或时区变化统一走缺日修复。
    # 连同分类表一起核验，避免只缺分类时页面永久回退而增量任务无法发现。
    checks = ' AND '.join(
        f'COALESCE(MAX(d.{key}),0)=COALESCE(SUM(c.{key}),0)'
        for key in (*daily.AMOUNTS,'booked'))
    cur.execute(f"""SELECT business_day FROM (
        SELECT d.business_day,d.basis FROM amazon_finance_daily d
        LEFT JOIN amazon_finance_daily_categories c USING (scope_id,currency,basis,business_day)
        WHERE d.scope_id=%s AND d.currency=%s AND d.basis IN %s AND d.revision=%s AND d.zone_name=%s
        AND d.business_day BETWEEN %s AND %s GROUP BY d.business_day,d.basis
        HAVING MAX(d.category_count)=COUNT(c.category) AND {checks}
        ) complete_days GROUP BY business_day HAVING COUNT(*)=%s""",
        (account.scope,currency,tuple(queries.BASES),daily.REVISION,account.zone.key,
         first,last,len(queries.BASES)))
    ready = {r['business_day'] for r in cur.fetchall()}
    start = None
    for day in daily.dates(first,last):
        if start and (day in ready or (day-start).days>=31):
            yield start,day-daily.DAY
            start = None
        if start is None and day not in ready:
            start = day
    if start:
        yield start,last


def save_window(cur,account,currency,first,last):
    days = list(daily.dates(first,last))
    start,end = daily.midnight(account,first),daily.midnight(account,last+daily.DAY)
    line_count = queries.check_source(cur,queries.Period(account,currency,start,end))
    headers,items = [],[]
    for basis in queries.BASES:
        period = queries.Period(account,currency,start,end,basis)
        rows,categories = queries.raw_daily(cur,period)
        if not rows.keys()<=set(days):
            raise daily.InconsistentLedger('汇总日期超出业务时间窗')
        if basis in ('all','released') and sum(r[k] for r in rows.values() for k in daily.BUCKETS)!=line_count:
            raise daily.InconsistentLedger('源明细与入账及排除行数之和不一致')
        by_day = defaultdict(list)
        for (day,category),row in categories.items():
            by_day[day].append(row)
            items.append((account.scope,currency,day,basis,category,
                          *(row.get(k) for k in daily.AMOUNTS),row['booked']))
        for day in days:
            row = rows.get(day) or daily.empty_day(day)
            if not daily.balanced(row,by_day[day]):
                raise daily.InconsistentLedger('分类与日汇总金额或行数不一致')
            headers.append((account.scope,currency,day,basis,account.zone.key,daily.REVISION,
                            *(row.get(k) for k in daily.AMOUNTS),*(row[k] for k in daily.BUCKETS),
                            row['unmatched'],row['untyped'],row['category_count']))

    daily.remove(cur,account.scope,currency,days)
    cur.executemany("""INSERT INTO amazon_finance_daily
        (scope_id,currency,business_day,basis,zone_name,revision,income,expenses,earnings,fees,other,
         booked,linked,pending,cash,unknown,unmatched,untyped,category_count,updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP())""",headers)
    if items:
        cur.executemany("""INSERT INTO amazon_finance_daily_categories
            (scope_id,currency,business_day,basis,category,income,expenses,earnings,fees,other,booked)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",items)


def rebuild(db,cur,account,force=False):
    """调用方持有单店锁，按窗口提交；发生异常由外层回滚当前窗口。"""
    cur.execute("""SELECT currency,MIN(posted_at) first_at,MAX(posted_at) last_at
        FROM amazon_finance_events WHERE scope_id=%s GROUP BY currency""",(account.scope,))
    bounds = cur.fetchall()
    if force:
        # 全量初始化先撤下原结果，中断后缺行会自动回退并在下次增量补齐。
        for table in ('amazon_finance_daily_categories','amazon_finance_daily'):
            cur.execute(f'DELETE FROM {table} WHERE scope_id=%s',(account.scope,))
        db.commit()
    count = 0
    for row in bounds:
        currency = row['currency']
        first,last = daily.local_bounds(account,row)
        for left,right in missing_windows(cur,account,currency,first,last):
            save_window(cur,account,currency,left,right)
            db.commit()
            count += (right-left).days+1
    print(f'店铺 {account.id} 每日汇总重算 {count} 个币种日期，覆盖 {len(bounds)} 种货币',flush=True)
    return count
