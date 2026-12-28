"""经营购买日与平台原交易日双向对账。两侧独立求和，绝不把余差归到某个费用。"""
from collections import defaultdict
from decimal import Decimal
from services.amazon_finance import queries as q
from .calendar import DAY, as_day, bounds, overview, supported
from . import reconciliation_sources as src


def source_dates(cur,p,first,last):
    """同一笔发货/退款按原交易日核对，释放副本仅用于找回原始交易。"""
    cur.execute(f"""SELECT s.source_kind,
        SUM(IF(COALESCE(d.posted_at,e.posted_at)<%s OR COALESCE(d.posted_at,e.posted_at)>=%s,
            COALESCE(s.sales,0)-s.fba-s.commission-s.refund,0)) outside_amount
        FROM report_business_sources s JOIN amazon_finance_events e
          ON e.scope_id=s.scope_id AND e.transaction_id=s.source_id
        LEFT JOIN amazon_finance_events d ON d.scope_id=e.scope_id AND d.transaction_id=e.deferred_id
        WHERE s.scope_id=%s AND s.report_date BETWEEN %s AND %s AND {src.HAS_REPORT}
          AND s.source_kind IN ('shipment','refund') GROUP BY s.source_kind""",
        (p.start,p.end,p.account.scope,first,last,p.account.id))
    return {r['source_kind']:r['outside_amount'] for r in cur.fetchall()}


def _page(args, first, last):
    try:
        page, size = int(args.get('page',1)), int(args.get('size',10))
    except (TypeError, ValueError):
        raise q.Invalid('每日核对分页无效') from None
    count = (last-first).days+1
    if size not in (10,20,50) or page<1 or (page-1)*size>=count:
        raise q.Invalid('每日核对分页无效')
    end = last-(page-1)*size*DAY
    return max(first,end-(size-1)*DAY),end,count


def compare(cur, args, *, trace=False):
    p = q.period(cur,dict(args,basis='all'))
    a = p.account
    first,last = as_day(args['start']),as_day(args['end'])
    if not supported(a) or p.currency!=a.currency:
        raise q.Invalid('经营对账目前仅支持美国站美元日报')
    if (last-first).days>1095:
        raise q.Invalid('请分段查询，每次最多 1096 天')
    if trace:
        return src.trace(cur,p,args,first,last)
    left,right,count = _page(args,first,last)
    # 全期核对首屏仅带本页日期。翻页直接收窄查询，不能用分页区间重算顶部总额。
    daily_only = args.get('view')=='days'
    if daily_only:
        first,last = left,right
        p = q.Period(a,p.currency,q.daily.midnight(a,left),q.daily.midnight(a,right+DAY),'all')
    sku_ads = 'NULL' if daily_only else """(SELECT SUM(s.ad_cost) FROM sku_profit s
        WHERE s.shop_id=b.shop_id AND s.report_date=b.report_date)"""
    cur.execute(f"""SELECT b.report_date,b.gross_profit,b.product_cost,b.headway_cost,b.ad_cost,
        h.pending_qty,h.missing_prices,h.ads_ready,h.unassigned_refund,{sku_ads} sku_ads
        FROM report_business b LEFT JOIN report_business_checks h
        ON h.scope_id=%s AND h.report_date=b.report_date
        WHERE b.shop_id=%s AND b.report_type='daily' AND b.report_date BETWEEN %s AND %s""",
        (a.scope,a.id,first,last))
    reports = {r['report_date']:r for r in cur.fetchall()}
    cur.execute(f"""SELECT report_date,source_kind,SUM({src.SOURCE_AMOUNT}) amount
        FROM report_business_sources WHERE scope_id=%s AND report_date BETWEEN %s AND %s
        GROUP BY report_date,source_kind""",(a.scope,first,last))
    amounts = defaultdict(lambda:defaultdict(lambda:[Decimal(0),Decimal(0)]))
    for r in cur.fetchall():
        if r['report_date'] not in reports:
            continue
        key = r['source_kind']
        amounts[r['report_date']]['estimate' if key=='estimate_fee' else key][0] += r['amount']
    for day,r in reports.items():
        amounts[day]['ads'][0] -= r['ad_cost']

    day_sql,offsets = q.business_date_sql(p)
    cross = defaultdict(Decimal)
    missing_order = 0
    deferred_refund = Decimal(0)
    if daily_only:
        # 仍从流水独立求和，翻页无需查询订单跨期、SKU 广告和费用类别。
        cur.execute(f"""SELECT {day_sql} business_day,SUM(l.amount) amount
            {src.ENTRIES} WHERE {src.BUCKET}='booked' GROUP BY business_day""",offsets+p.params)
    else:
        # 每笔交易的拆分行从 1 编号。发货与配送费优惠分组时，缺单提示仅统计一次。
        cur.execute(f"""SELECT {day_sql} business_day,{src.ENTRY_KEY} entry_key,
            SUM(l.amount) amount,COUNT(*) line_count,
            SUM(IF(t.kind='Refund' AND t.status='DEFERRED',l.amount,0)) deferred_refund,
            SUM(IF(o.purchase_date<%s OR o.purchase_date>=%s,l.amount,0)) outside_amount,
            COUNT(DISTINCT IF(t.kind IN ('Shipment','Refund') AND o.purchase_date IS NULL
                AND l.line_no=1,t.transaction_id,NULL)) no_order
            {src.ENTRIES}
            LEFT JOIN amazon_orders o ON t.kind IN ('Shipment','Refund') AND o.shop_id=%s
            AND o.marketplace_id=%s AND o.amazon_order_id=t.order_id COLLATE utf8mb4_unicode_ci
            WHERE {src.BUCKET}='booked'
            GROUP BY business_day,entry_key""",
            offsets+src.ENTRY_PARAMS+bounds(first,last,a.zone)+p.params+(a.id,a.market))
    lines = defaultdict(int)
    for r in cur.fetchall():
        if daily_only:
            amounts[r['business_day']]['total'][1] += r['amount']
            continue
        key,day = r['entry_key'],r['business_day']
        if key in ('shipment','refund') and day in reports:
            cross[key] += r['outside_amount']
        deferred_refund += r['deferred_refund']
        missing_order += r['no_order']
        amounts[day][key][1] += r['amount']
        lines[key] += r['line_count']

    ledger = q.summary(cur,p,'overview')
    targets = {as_day(r['name']):r['net'] for r in ledger['days']}
    cur.execute("""SELECT report_date FROM amazon_finance_report_queue
        WHERE scope_id=%s AND report_date BETWEEN %s AND %s""",(a.scope,first,last))
    queued = {r['report_date'] for r in cur.fetchall()}
    days = []
    for i in range((last-first).days+1):
        day = last-i*DAY
        report = reports.get(day)
        target = targets.get(day,0)
        original = delta = residual = None
        if report:
            original = sum(report[k] for k in ('gross_profit','product_cost','headway_cost'))
            delta = sum(y-x for x,y in amounts[day].values())
            residual = target-original-delta
        days.append(dict(day=day,business=original,finance=target,delta=delta,residual=residual,
                         queued=day in queued,checked=bool(report and report['pending_qty'] is not None),
                         pending=report['pending_qty'] if report else None,
                         ads_ready=report['ads_ready'] if report else None))
    page = dict(days=[r for r in days if left<=r['day']<=right],day_count=count)
    if daily_only:
        return page

    def total(field):
        return sum((r[field] or 0 for r in reports.values()),Decimal(0))

    profit,product,headway = (total(x) for x in ('gross_profit','product_cost','headway_cost'))
    opening = profit+product+headway
    outside = source_dates(cur,p,first,last)
    categories = []
    # 保留全期平台数。缺报日不将经营侧当作零，也不将这些日期的流水计入正常调整。
    for key,label in src.LABELS.items():
        if not lines[key] and not any(key in v for v in amounts.values()):
            continue
        business = finance = awaiting = Decimal(0)
        for day,v in amounts.items():
            if key not in v:
                continue
            x,y = v[key]
            finance += y
            if day in reports:
                business += x
            else:
                awaiting += y
        delta = finance-awaiting-business
        timing = cross[key]-outside.get(key,0) if key in ('shipment','refund') else None
        categories.append(dict(key=key,label=label,business=business,finance=finance,delta=delta,
                               awaiting=awaiting,lines=lines[key],timing=timing,
                               other=delta-timing if timing is not None else None))
    delta = sum((r['delta'] for r in categories),Decimal(0))
    awaiting = sum((r['awaiting'] for r in categories),Decimal(0))
    return dict(clock=overview(cur,a.id)[0],profit=profit,product=product,headway=headway,
                opening=opening,finance=ledger['net'],delta=delta,awaiting=awaiting,
                residual=ledger['net']-opening-delta-awaiting,unreported=len(days)-len(reports),
                **page,categories=categories,missing=total('missing_prices'),pending=total('pending_qty'),
                unassigned=total('unassigned_refund'),ads_gap=total('ad_cost')-total('sku_ads'),
                unchecked=sum(r['business'] is not None and not r['checked'] for r in days),queued=len(queued),
                ads_missing=sum(r['ads_ready']==0 for r in days),unknown=ledger['counts'].get('unknown',0),
                deferred_refund=deferred_refund,missing_order=missing_order,unmatched=ledger['unmatched'],
                progress=ledger['progress'],report_count=len(reports),
                day_differences=sum(bool(r['residual']) for r in days))

