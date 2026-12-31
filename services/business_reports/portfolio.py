"""经营工作台只读查询。日报为金额依据，SKU 只用于期间动销去重。"""
from core.database import transaction
from core.validation import DomainError
from . import periods, calendar
from .filters import _to_json_serializable

FIELDS = ('total_sales', 'total_cost', 'product_cost', 'headway_cost', 'ad_cost',
          'refund_amount', 'fba_fees', 'platform_fees', 'gross_profit', 'order_count')


def order_sources(stores, args):
    """按日报冻结的原订单归属取数。一个订单的多件商品或多次退款只占一行。"""
    kinds = ('refund',) if args.get('has_refund') == '1' else ('shipment', 'estimate')
    if args['business_report'] != '1' or not args.get('currency'):
        raise ValueError('请指定经营报表和币种')
    first, last = periods.date_range(args)
    bindings = tuple((a.id, a.scope) for a in stores
                     if calendar.supported(a) and a.currency == args['currency'])
    if not bindings:
        return 'SELECT NULL shop_id, NULL order_id, NULL refund WHERE 0', []
    return """SELECT h.shop_id, s.order_id COLLATE utf8mb4_unicode_ci AS order_id, SUM(s.refund) refund
        FROM report_business_checks h
        JOIN report_business_sources s USING(scope_id,report_date)
        WHERE (h.shop_id,h.scope_id) IN %s AND h.report_date BETWEEN %s AND %s
          AND s.source_kind IN %s AND s.order_id IS NOT NULL
          AND EXISTS (SELECT 1 FROM report_business b WHERE b.shop_id=h.shop_id
                      AND b.report_type='daily' AND b.report_date=h.report_date)
        GROUP BY h.shop_id, s.order_id COLLATE utf8mb4_unicode_ci""", [bindings, first, last, kinds]


def rates(row):
    row['gross_profit_rate'] = periods.ratio(row['gross_profit'], row['total_sales'])
    row['ad_rate'] = periods.ratio(row['ad_cost'], row['total_sales'])
    row['refund_rate'] = periods.ratio(row['refund_amount'], row['total_sales'])


def active_skus(cur, stores, first, last, group, by_period, spans):
    # 完整周期无需逐行关联日报。对缺报店铺只统计已生成日报日期内的动销商品。
    incomplete = {sid for key,start,end in spans for sid in stores
                  if by_period.get(key,{}).get(sid,{}).get('days',0)!=(end-start).days+1}
    output = {}
    for ids, guard in ((tuple(stores.keys()-incomplete), ''), (tuple(incomplete), """
        AND EXISTS (SELECT 1 FROM report_business b WHERE b.shop_id=r.shop_id
            AND b.report_type='daily' AND b.report_date=r.report_date)""")):
        if not ids:
            continue
        cur.execute(f"""SELECT {group} period_start,r.shop_id,COUNT(DISTINCT BINARY r.sku) n
            FROM sku_profit r WHERE r.shop_id IN %s AND r.report_date BETWEEN %s AND %s
            AND r.sales_qty>0 {guard} GROUP BY period_start,r.shop_id""", (ids, first, last))
        output.update({(r['period_start'], r['shop_id']):r['n'] for r in cur.fetchall()})
    return output


def _read(cur, ids, first, last, group):
    sums = ','.join(f'SUM(r.{k}) {k}' for k in FIELDS)
    cur.execute(f"""SELECT {group} period_start,r.shop_id,COUNT(*) days,MAX(r.sku_count) sku_count,
        COUNT(DISTINCT report_date) distinct_days, SUM(IF(r.data_status='settled',0,1)) partial,{sums}
        FROM report_business r WHERE r.shop_id IN %s AND r.report_type='daily'
        AND r.report_date BETWEEN %s AND %s GROUP BY period_start,r.shop_id""", (ids, first, last))
    rows = cur.fetchall()
    if any(r['days'] != r['distinct_days'] for r in rows):
        raise RuntimeError('经营日报同店同日重复，已停止汇总')
    return rows


def _attach_checks(cur, stores, args, result):
    """日报按日期或展开后的店铺汇总核对量。缺核对记录时不显示不完整的合计。"""
    detail = args.get('level') == 'shop'
    rows = {r['shop_id'] if detail else r['start']: r
            for r in result['list' if detail else 'trend'] if r['days']}
    if not rows:
        return
    ids = rows if detail else stores
    bindings = tuple((sid, stores[sid].scope) for sid in ids)
    group = 'h.shop_id' if detail else 'h.report_date'
    # 独立查核对表，避免把队列或核对记录引入金额汇总。
    cur.execute(f"""SELECT {group} bucket, COUNT(*) reports, MAX(h.shop_id) shop_id,
            SUM(h.verified_qty) verified_qty, SUM(h.pending_qty) pending_qty,
            SUM(h.pending_orders) pending_orders, SUM(h.missing_prices) missing_prices,
            SUM(ABS(h.unassigned_refund)) unassigned_refund, MIN(h.ads_ready) ads_ready,
            MAX(h.checked_at) checked_at, MAX(q.attempts) attempts
        FROM report_business_checks h
        LEFT JOIN amazon_finance_report_queue q USING(scope_id,report_date)
        WHERE (h.shop_id,h.scope_id) IN %s AND h.report_date BETWEEN %s AND %s
          AND EXISTS (SELECT 1 FROM report_business b WHERE b.shop_id=h.shop_id
                      AND b.report_type='daily' AND b.report_date=h.report_date)
        GROUP BY {group}""", (bindings, args['start_date'], args['end_date']))
    for check in cur.fetchall():
        key = check.pop('bucket')
        row = rows.get(key if detail else str(key))
        if row and check.pop('reports') == row['days']:
            if not detail and len(stores) > 1:
                # 合计行点开店铺再查订单，不能把多店订单归到任一单店。
                check.pop('shop_id')
            row['check_info'] = check


def _covered_days(cur, stores, args, result):
    """同日多店只计一天。仅跨店且周月缺报时需要另查日期交集内的去重天数。"""
    summary = result['summary']
    if len(stores) == 1:
        return summary['days']
    if args.get('type', 'daily') == 'daily':
        return sum(row['days'] > 0 for row in result['trend'])
    if summary['days'] == summary['expected']:
        return summary['days'] // len(stores)
    cur.execute("""SELECT COUNT(DISTINCT report_date) AS days
        FROM report_business WHERE shop_id IN %s AND report_type='daily'
        AND report_date BETWEEN %s AND %s""", (tuple(stores), args['start_date'], args['end_date']))
    return cur.fetchone()['days']


def workspace(args):
    if args.get('level', 'period') not in ('period', 'shop'):
        raise DomainError('经营报表层级无效')
    with transaction() as cur:
        stores, meta = periods.scope(cur, args)
        result = periods.summary(cur, stores, args, FIELDS, rates, _read, sku_counts=active_skus)
        if args.get('type', 'daily') == 'daily':
            _attach_checks(cur, stores, args, result)
        if args.get('level','period') == 'period':
            if result['summary']:
                result['summary']['covered_days'] = _covered_days(cur, stores, args, result)
            meta['cutoff'] = calendar.overview(cur, stores=stores)
        return _to_json_serializable({**meta, **result})
