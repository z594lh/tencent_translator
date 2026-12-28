"""经营购买日与平台原交易日双向对账。两侧独立求和，绝不把余差归到某个费用。"""
from collections import defaultdict
from decimal import Decimal
from services.amazon_finance import queries as q
from .calendar import as_day, bounds, overview, supported

LABELS = {
    'shipment':'发货净额', 'estimate':'未匹配发货的暂估净额', 'refund':'退款净额',
    'fba_credit':'FBA 配送费优惠', 'ads':'广告费', 'service':'平台服务费及冲正', 'removal':'移除及弃置',
    'reimbursement':'库存赔偿', 'other':'其他平台交易'
}


def category(kind):
    if kind.startswith('ServiceFee'):
        return 'service'
    return {'FbaPromo':'fba_credit','Shipment':'shipment','Refund':'refund','ProductAdsPayment':'ads',
            'RemovalShipment':'removal','FBAInventoryReimbursement':'reimbursement'}.get(kind,'other')


def source_dates(cur,p,first,last):
    """同一笔发货/退款按原交易日核对，释放副本仅用于找回原始交易。"""
    cur.execute("""SELECT s.source_kind,
        SUM(IF(COALESCE(d.posted_at,e.posted_at)<%s OR COALESCE(d.posted_at,e.posted_at)>=%s,
            COALESCE(s.sales,0)-s.fba-s.commission-s.refund,0)) outside_amount
        FROM report_business_sources s JOIN amazon_finance_events e
          ON e.scope_id=s.scope_id AND e.transaction_id=s.source_id
        LEFT JOIN amazon_finance_events d ON d.scope_id=e.scope_id AND d.transaction_id=e.deferred_id
        WHERE s.scope_id=%s AND s.report_date BETWEEN %s AND %s
          AND s.source_kind IN ('shipment','refund') GROUP BY s.source_kind""",
        (p.start,p.end,p.account.scope,first,last))
    return {r['source_kind']:r['outside_amount'] for r in cur.fetchall()}


def compare(cur, args, *, trace=False):
    p = q.period(cur,dict(args,basis='all'))
    a = p.account
    first,last = as_day(args['start']),as_day(args['end'])
    if not supported(a) or p.currency!=a.currency:
        raise q.Invalid('经营对账目前仅支持美国站美元日报')
    if trace and first!=last:
        raise q.Invalid('请按天查看来源')
    if (last-first).days>1095:
        raise q.Invalid('请分段查询，每次最多 1096 天')
    cur.execute("""SELECT b.report_date,b.gross_profit,b.product_cost,b.headway_cost,b.ad_cost,
        h.pending_qty,h.missing_prices,h.ads_ready,h.unassigned_refund,
        (SELECT SUM(s.ad_cost) FROM sku_profit s WHERE s.shop_id=b.shop_id
        AND s.report_date=b.report_date) sku_ads
        FROM report_business b LEFT JOIN report_business_checks h
        ON h.scope_id=%s AND h.report_date=b.report_date
        WHERE b.shop_id=%s AND b.report_type='daily' AND b.report_date BETWEEN %s AND %s""",
        (a.scope,a.id,first,last))
    reports = {r['report_date']:r for r in cur.fetchall()}
    # 经营按订单购买日；平台采用与财务总览相同的去重规则。明细只读单日。
    fields = 'order_id,sku,source_id,reason,' if trace else ''
    group = 'order_id,sku,source_id,reason,' if trace else ''
    cur.execute(f"""SELECT report_date,{fields}source_kind,
        SUM(COALESCE(sales,0)-fba-commission-refund) amount
        FROM report_business_sources WHERE scope_id=%s AND report_date BETWEEN %s AND %s
        GROUP BY report_date,{group}source_kind""",(a.scope,first,last))
    amounts = defaultdict(lambda:defaultdict(lambda:[Decimal(0),Decimal(0)]))
    rows = []

    def record(day,key,side,amount,kind,reference=None,order=None,sku=None):
        amounts[day][key][side] += amount
        if trace:
            rows.append(dict(side=side,label=LABELS[key],kind=kind,amount=amount,
                             reference=reference,order=order,sku=sku))

    for r in cur.fetchall():
        key = r['source_kind']
        record(r['report_date'],'estimate' if key=='estimate_fee' else key,0,r['amount'],
               key,r.get('source_id'),r.get('order_id'),r.get('sku'))
    for day,r in reports.items():
        record(day,'ads',0,-r['ad_cost'],'spCampaigns')
    day_sql,offsets = q.business_date_sql(p)
    storage_start,storage_end = bounds(first,last,a.zone)
    cross = defaultdict(Decimal)
    missing_order = 0
    deferred_refund = Decimal(0)
    fields = 't.order_id,t.transaction_id,' if trace else ''
    # SKU 利润按配送费 Base 扣费。平台返还项单列，避免把费率优惠误解为跨期。
    cur.execute(f"""SELECT {day_sql} business_day,{fields}
        CASE WHEN t.kind='Shipment' AND l.item_path='Expenses / AmazonFees / FBAPerUnitFulfillmentFee / Promo'
             THEN 'FbaPromo' ELSE t.kind END entry_type,SUM(l.amount) amount,
        SUM(IF(t.kind='Refund' AND t.status='DEFERRED',l.amount,0)) deferred_refund,
        SUM(IF(o.purchase_date<%s OR o.purchase_date>=%s,l.amount,0)) outside_amount,
        COUNT(DISTINCT IF(t.kind IN ('Shipment','Refund') AND o.purchase_date IS NULL,t.transaction_id,NULL)) no_order
        FROM
        (SELECT e.scope_id,e.transaction_id,e.posted_at,e.kind,e.order_id,e.status,
        {q.TRANSACTION_EVENT} event_bucket FROM amazon_finance_events e {q.PERIOD_FILTER}
        LIMIT 18446744073709551615) t JOIN amazon_finance_entries l
        ON l.scope_id=t.scope_id AND l.transaction_id=t.transaction_id
        LEFT JOIN amazon_orders o ON t.kind IN ('Shipment','Refund') AND o.shop_id=%s
        AND o.marketplace_id=%s AND o.amazon_order_id=t.order_id COLLATE utf8mb4_unicode_ci
        WHERE IF(t.event_bucket='adhoc',{q.MICRO_DEPOSIT},t.event_bucket)='booked'
        GROUP BY business_day,{fields}entry_type""",offsets+(storage_start,storage_end)+p.params+(a.id,a.market))
    for r in cur.fetchall():
        if r['entry_type'] in ('Shipment','Refund'):
            cross[category(r['entry_type'])] += r['outside_amount']
        deferred_refund += r['deferred_refund']
        missing_order += r['no_order']
        record(r['business_day'],category(r['entry_type']),1,r['amount'],r['entry_type'],
               r.get('transaction_id'),r.get('order_id'))
    if trace:
        return rows

    ledger = q.summary(cur,p,'overview')
    targets = {as_day(r['name']):r['net'] for r in ledger['days']}
    cur.execute("""SELECT report_date FROM amazon_finance_report_queue
        WHERE scope_id=%s AND report_date BETWEEN %s AND %s""",(a.scope,first,last))
    queued = {r['report_date'] for r in cur.fetchall()}
    def total(field):
        return sum((r[field] or 0 for r in reports.values()),Decimal(0))

    profit,product,headway = (total(x) for x in ('gross_profit','product_cost','headway_cost'))
    opening = profit+product+headway
    outside = source_dates(cur,p,first,last)
    categories = []
    for key,label in LABELS.items():
        business,finance = (sum((v[key][i] for v in amounts.values()),Decimal(0)) for i in (0,1))
        timing = cross[key]-outside.get(key,0) if key in ('shipment','refund') else None
        categories.append(dict(label=label,business=business,finance=finance,delta=finance-business,
                               timing=timing,other=finance-business-timing if timing is not None else None))
    days = []
    for day in sorted(set(amounts)|set(targets)|queued,reverse=True):
        report = reports.get(day)
        original = sum(report[k] for k in ('gross_profit','product_cost','headway_cost')) if report else 0
        delta = sum(y-x for x,y in amounts[day].values())
        target = targets.get(day,0)
        days.append(dict(day=day,business=original if report else None,finance=target,
                         delta=delta,residual=target-original-delta,queued=day in queued,
                         checked=bool(report and report['pending_qty'] is not None),
                         pending=report['pending_qty'] if report else None,
                         ads_ready=report['ads_ready'] if report else None))
    delta = sum(r['delta'] for r in categories)
    return dict(clock=overview(cur,a.id)[0],profit=profit,product=product,headway=headway,
                opening=opening,finance=ledger['net'],delta=delta,residual=ledger['net']-opening-delta,
                days=days,categories=categories,missing=total('missing_prices'),pending=total('pending_qty'),
                unassigned=total('unassigned_refund'),ads_gap=total('ad_cost')-total('sku_ads'),
                unchecked=sum(not r['checked'] for r in days),queued=len(queued),
                ads_missing=sum(r['ads_ready']==0 for r in days),unknown=ledger['counts'].get('unknown',0),
                deferred_refund=deferred_refund,missing_order=missing_order,unmatched=ledger['unmatched'],progress=ledger['progress'],report_count=len(reports),
                day_differences=sum(bool(r['residual']) for r in days))

