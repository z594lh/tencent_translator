"""在经营日报同一事务冻结核对依据，按店铺和日期覆盖，原始财务账本始终只读。"""
from collections import defaultdict
from decimal import Decimal
from .calendar import as_day

AD_TYPES = ('spCampaigns','spAdvertisedProduct')
PENDING_REASONS = ('order_item', 'fba_replacement_order', 'listing', 'promotion', 'missing_price')


def ad_coverage(cur, sid, day):
    cur.execute("""SELECT report_type FROM amazon_ads_report_cache WHERE shop_id=%s
        AND report_date=%s AND report_type IN %s AND insert_flag=1
        UNION SELECT DISTINCT report_type FROM amazon_ads_raw_reports WHERE shop_id=%s
        AND report_date=%s AND report_type IN %s""",(sid,day,AD_TYPES,sid,day,AD_TYPES))
    return len(cur.fetchall()) == len(AD_TYPES)


def save(cur, day, priced, amounts):
    a = priced['account']
    lines, outstanding = [], set()
    pending_qty = 0
    verified_qty = 0
    for line, result, item_id in priced['results']:
        detail = result['evidence']
        tid = detail.get('transaction_id')
        pending = not tid or result['status'] != 'actual'
        if pending:
            outstanding.add(line['amazon_order_id'])
            pending_qty += result['quantity']
        else:
            verified_qty += result['quantity']
        reason = result['source']
        if result['line_amount'] is None:
            reason = 'missing_price'
        elif pending and reason not in PENDING_REASONS:
            reason = 'promotion'
        lines.append((line['amazon_order_id'], line['seller_sku'], 'shipment' if tid else 'estimate',
            tid or item_id, line['order_status'], result['quantity'], result['line_amount'],
            detail.get('fba',0), detail.get('commission',0), 0,
            reason))
    for sku, (fba, commission) in priced['estimated_fees'].items():
        lines.append((None,sku,'estimate_fee',None,None,0,0,fba,commission,0,None))
    for oid,tid,amount in priced['refund_sources']:
        lines.append((oid,None,'refund',tid,None,0,0,0,0,amount,None))
    for idx, field in enumerate(('total_sales','total_fba_fees','total_commission','refund_amount'),6):
        if sum((r[idx] or 0 for r in lines), Decimal(0)) != amounts[field]:
            raise ValueError('经营对账来源与日报不符 '+field)
    cur.execute("DELETE FROM report_business_sources WHERE scope_id=%s AND report_date=%s",(a.scope,day))
    if lines:
        cur.executemany("""INSERT INTO report_business_sources
            (scope_id,report_date,line_no,order_id,sku,source_kind,source_id,order_status,qty,sales,fba,commission,refund,reason)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            [(a.scope,day,i,*r) for i,r in enumerate(lines,1)])
    cur.execute("""INSERT INTO report_business_checks
        (scope_id,shop_id,report_date,zone_name,verified_qty,pending_qty,pending_orders,missing_prices,
         unassigned_refund,ads_ready,checked_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP())
        ON DUPLICATE KEY UPDATE zone_name=VALUES(zone_name),verified_qty=VALUES(verified_qty),
        pending_qty=VALUES(pending_qty),pending_orders=VALUES(pending_orders),missing_prices=VALUES(missing_prices),
        unassigned_refund=VALUES(unassigned_refund),ads_ready=VALUES(ads_ready),checked_at=VALUES(checked_at)""",
        (a.scope,a.id,day,a.zone.key,verified_qty,pending_qty,len(outstanding),
         sum(priced['pricing_warnings']['missing_prices'].values()),priced['refunds'].get(None,0),
         int(priced['ads_ready'])))


def validate_skus(cur,sid,day,daily,unassigned):
    """只核对同口径金额。广告分别取活动和商品报告，差异在对账页列示。"""
    cur.execute("""SELECT SUM(sales_amount) total_sales,SUM(product_cost) total_product_cost,
        SUM(headway_cost) total_headway,SUM(fba_fees) total_fba_fees,SUM(platform_fees) total_commission,
        SUM(refund_amount) refund_amount FROM sku_profit WHERE shop_id=%s AND report_date=%s""",(sid,day))
    for field,amount in cur.fetchone().items():
        expected = daily[field] - (unassigned if field=='refund_amount' else 0)
        if (amount or 0) != expected.quantize(Decimal('0.01')):
            raise ValueError('SKU 与店铺同口径金额不一致，已阻止发布 '+field)


def details(cur, a, day):
    day = as_day(day)
    cur.execute("""SELECT s.order_id,s.sku,s.order_status,s.qty,s.sales,s.reason,
        o.order_status current_status FROM report_business_sources s
        LEFT JOIN amazon_orders o ON o.shop_id=%s AND o.marketplace_id=%s
        AND o.amazon_order_id=s.order_id COLLATE utf8mb4_unicode_ci
        WHERE s.scope_id=%s AND s.report_date=%s
          AND (s.source_kind='estimate' OR (s.source_kind='shipment' AND s.reason IN %s))
        ORDER BY s.order_id,s.sku""",(a.id,a.market,a.scope,day,PENDING_REASONS))
    return list(cur.fetchall())


def attach(cur, rows, shops):
    groups = defaultdict(list)
    for row in rows:
        groups[row['shop_id']].append(row)
    for a in shops:
        if not a or a.id not in groups:
            continue
        group = groups[a.id]
        cur.execute("""SELECT h.report_date,h.verified_qty,h.pending_qty,h.pending_orders,h.missing_prices,
            h.unassigned_refund,h.ads_ready,h.checked_at,q.attempts FROM report_business_checks h
            LEFT JOIN amazon_finance_report_queue q USING(scope_id,report_date)
            WHERE h.scope_id=%s AND h.report_date IN %s""",(a.scope,tuple(r['report_date'] for r in group)))
        checks = {r['report_date']:r for r in cur.fetchall()}
        for row in group:
            row['check_info'] = checks.get(row['report_date'])

