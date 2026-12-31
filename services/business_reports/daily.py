"""经营日报和 SKU 利润的同日事务入口。"""
from decimal import Decimal
from core.database import get_db_connection
from functools import lru_cache
from services.costing.profit import get_exchange_rate, get_unit_costs
from services import selling_prices
from services.business_reports import calendar, checks
from services.amazon_finance.report_queue import still_pending
from services.amazon_finance.orders.fees import fee_quote
from services.business_reports.repository import _log_generation_start, _log_generation_end, _get_active_shops
from services.business_reports.sku_profit import _write_sku_profit
from services.incident_center.business import report_day, sync_result


def _estimated_selling_fees(cursor, sid, sku, quantity, sales):
    """统一原有未结算FBA/佣金估算，不改变费率优先级或成本公式。"""
    if not quantity:
        return Decimal(0), Decimal(0)
    row = fee_quote(cursor,sid,sku)
    fba = Decimal(str(row['real_fba_fee'] or row['fba_fee'] or 0)) if row else Decimal(0)
    rate = Decimal(str(row['real_commission_rate'] or row['commission_rate'] or '.15')) if row else Decimal('.15')
    return fba * quantity, (sales * rate).quantize(Decimal('.01'))


def _generate_priced_daily(cursor, sid, report_date, costs_for, priced):
    """店铺与SKU使用同一批成交价，费用和利润沿用现有算法。"""
    sales = sum(priced['financial_sales'].values(), Decimal(0))
    sales += sum((r['sales'] for r in priced['unfinished'].values()), Decimal(0))
    quantities = dict(priced['financial_qty'])
    fba = sum((r['fba'] for r in priced['fees'].values()), Decimal(0))
    commission = sum((r['commission'] for r in priced['fees'].values()), Decimal(0))
    priced['estimated_fees'] = {}
    for sku, row in priced['unfinished'].items():
        quantities[sku] = quantities.get(sku, 0) + row['qty']
        extra_fba, extra_commission = _estimated_selling_fees(cursor, sid, sku, row['fee_estimate_qty'], row['sales'])
        priced['estimated_fees'][sku] = (extra_fba,extra_commission)
        fba += extra_fba
        commission += extra_commission
    product_cost = Decimal(0)
    headway = Decimal(0)
    for sku, quantity in quantities.items():
        costs = costs_for(sku)
        product_cost += (costs.purchase_cost_usd * quantity).quantize(Decimal('0.01'))
        headway += (costs.headway_cost_usd * quantity).quantize(Decimal('0.01'))
    cursor.execute("""SELECT COALESCE(SUM(cost),0) AS ad_sum FROM amazon_ads_raw_reports
        WHERE shop_id=%s AND report_date=%s AND report_type='spCampaigns'""", (sid, report_date))
    ads = Decimal(str(cursor.fetchone()['ad_sum'] or 0)).quantize(Decimal('0.01'))
    has_finance = bool(priced['financial_qty'])
    refund = sum(priced['refunds'].values(),Decimal(0))
    total_cost = product_cost + headway + fba + commission + ads + refund
    profit = sales - total_cost
    status = ('partial' if priced['unfinished'] else 'settled') if has_finance or not priced['unfinished'] else 'estimated'
    priced['ads_ready'] = checks.ad_coverage(cursor, sid, report_date)
    if (priced['pricing_warnings']['missing_prices'] or priced['pricing_warnings'].get('price_fallbacks')
            or priced['refunds'].get(None) or not priced['ads_ready']):
        status = 'partial'
    return {'total_sales':sales, 'order_count':priced['order_count'], 'sku_count':len(quantities),
            'total_product_cost':product_cost, 'total_headway':headway, 'total_fba_fees':fba,
            'total_commission':commission, 'ad_cost':ads, 'refund_amount':refund,
            'refund_rate':refund/sales if sales > 0 else Decimal(0), 'total_cost':total_cost,
            'gross_profit':profit, 'gross_profit_rate':profit/sales if sales > 0 else Decimal(0),
            'headway_ratio':headway/sales if sales > 0 else Decimal(0),
            'data_status':status}


def _upsert_daily_report(cursor, sid, report_date, d):
    """
    写入/更新日报行

    简介: 将预处理好的日报数据 INSERT 到 report_business，已存在则 UPDATE。
    参数 d 由 _generate_priced_daily 返回。
    """
    cursor.execute("""
        INSERT INTO report_business (
            shop_id, report_type, report_date, report_week, report_month, data_status,
            total_sales, total_cost, product_cost, gross_profit, gross_profit_rate,
            headway_cost, headway_ratio, order_count, sku_count,
            ad_cost, refund_amount, refund_rate, platform_fees, fba_fees
        ) VALUES (%s, 'daily', %s, '', '', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            data_status = VALUES(data_status),
            total_sales = VALUES(total_sales),
            total_cost = VALUES(total_cost),
            product_cost = VALUES(product_cost),
            gross_profit = VALUES(gross_profit),
            gross_profit_rate = VALUES(gross_profit_rate),
            headway_cost = VALUES(headway_cost),
            headway_ratio = VALUES(headway_ratio),
            order_count = VALUES(order_count),
            sku_count = VALUES(sku_count),
            ad_cost = VALUES(ad_cost),
            refund_amount = VALUES(refund_amount),
            refund_rate = VALUES(refund_rate),
            platform_fees = VALUES(platform_fees),
            fba_fees = VALUES(fba_fees),
            updated_at = NOW()
    """, (
        sid, report_date, d['data_status'],
        float(d['total_sales']), float(d['total_cost']), float(d['total_product_cost']),
        float(d['gross_profit']), float(d['gross_profit_rate']),
        float(d['total_headway']), float(d['headway_ratio']),
        d['order_count'], d['sku_count'],
        float(d['ad_cost']), float(d['refund_amount']), float(d['refund_rate']),
        float(d['total_commission']), float(d['total_fba_fees']),
    ))


def generate_business_daily(report_date, shop_id=None):
    """同一店铺、购买日、取价快照和事务生成经营日报与 SKU 利润。"""
    return _generate_order_reports(report_date, shop_id, business=True)


def generate_queued(row, *, published):
    """逐店变更必须在日期锁内按领取时的身份、版本和日报状态复核。"""
    return _generate_order_reports(str(row['report_date']), row['shop_id'], business=True,
                                   queued=row, published=published)


def generate_sku_profit(report_date, shop_id=None):
    """保留独立 SKU 重算入口，与经营日报使用相同写入逻辑。"""
    return _generate_order_reports(report_date, shop_id, business=False)


def write_order_day(conn, cursor, sid, report_date, *, observation=None):
    """单店单日核算，不提交。常规任务与停写期间离线重建共用。"""
    priced = selling_prices.day_data(sid, report_date, connection=conn)
    counts = {}
    rate = get_exchange_rate(cursor)
    # 单店单日同一事务内复用，跨店、跨日及失败重算都重新取成本与汇率。
    @lru_cache(maxsize=None)
    def costs_for(sku):
        return get_unit_costs(cursor, sku, rate, shop_id=sid)

    daily = _generate_priced_daily(cursor, sid, report_date, costs_for, priced)
    if priced['order_count'] or daily['ad_cost']:
        _upsert_daily_report(cursor, sid, report_date, daily)
    else:
        cursor.execute("""DELETE FROM report_business
            WHERE shop_id=%s AND report_type='daily' AND report_date=%s""", (sid, report_date))
    counts['business_daily'] = cursor.rowcount
    checks.save(cursor, report_date, priced, daily)
    counts['sku_profit'] = _write_sku_profit(cursor, sid, report_date, costs_for, priced)
    checks.validate_skus(cursor,sid,report_date,daily,priced['refunds'].get(None,0))
    if observation is not None:
        observation.update(priced)
    return counts, priced['pricing_warnings']


def _generate_order_reports(report_date, shop_id, *, business, queued=None, published=None):
    if calendar.as_day(report_date)>calendar.closed_day():
        raise ValueError('美国站该业务日尚未结束')
    conn = get_db_connection()
    lock = 'report_business_'+str(report_date)
    warnings = {}
    failed_shops = []
    affected = sku_affected = 0
    try:
        with conn.cursor() as cursor:
            # 例行日报、手动任务和财务修正共用日期锁，防止旧快照后写。
            cursor.execute("SELECT GET_LOCK(%s,30) acquired", (lock,))
            if not cursor.fetchone()['acquired']:
                raise RuntimeError('同日经营报表正在生成')
            shops = _get_active_shops(cursor, shop_id)
        conn.commit()
        for sid in shops:
            logs = {}
            try:
                if queued is not None:
                    with conn.cursor() as cursor:
                        if not still_pending(cursor, queued, published=published):
                            conn.rollback()
                            return {'status': 'superseded', 'shops_processed': 0}
                logs['business_daily'] = _log_generation_start('business_daily', report_date, sid)
                logs['sku_profit'] = _log_generation_start('sku_profit', report_date, sid)
                with conn.cursor() as cursor:
                    observation = {}
                    counts, warnings[sid] = write_order_day(conn, cursor, sid, report_date, observation=observation)
                conn.commit()
                report_day(sid, report_date, observation)
                sync_result('reports','daily_failed','经营日报核算失败',sid,False,ref=str(report_date))
                affected += counts['business_daily' if business else 'sku_profit']
                sku_affected += counts['sku_profit']
            except Exception as exc:
                conn.rollback()
                sync_result('reports','daily_failed','经营日报核算失败',sid,True,ref=str(report_date),
                            error=exc,day=report_date,level='critical')
                for log_id in logs.values():
                    if log_id:
                        _log_generation_end(log_id, 'failed', 0, str(exc)[:500])
                if len(shops)==1:
                    raise
                # 单店资料异常不能中断其他店。整批仍向调度器报告失败。
                failed_shops.append(f'{sid} ({type(exc).__name__})')
                continue
            for name, log_id in logs.items():
                if log_id:
                    _log_generation_end(log_id, 'success', counts[name])
        if failed_shops:
            raise RuntimeError('部分店铺报表生成失败，详见报表日志 '+', '.join(failed_shops))
        return {"status": "success" if warnings else "skipped", "affected_rows": affected,
                "shops_processed": len(warnings), "pricing_warnings": warnings, "sku_rows": sku_affected}
    finally:
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT RELEASE_LOCK(%s)", (lock,))
        finally:
            conn.close()
