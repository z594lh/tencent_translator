"""
报表数据生成器

简介: 从业务表自动聚合生成四类核心报表 + 一键调度入口。

数据来源:
  - 商品收入：services.selling_prices 统一解析实际商品净额与待成交暂估价
  - 费用及内部成本：原财务明细、费用缓存与 profit_calculator
  - 广告费:                amazon_ads_raw_reports
  - 退款:                  统一财务账本已释放退款，按原购买日及商品归属

生成策略:
  - 幂等: INSERT ... ON DUPLICATE KEY UPDATE
  - 事务: 单店铺单周期一个事务
  - 日志: report_generation_log 记录每次耗时和结果
  - 时区: 美国站经营日使用 America/Los_Angeles，原始订单保留固定偏移

模块入口:
  - generate_yesterday_reports() — 手动重算最近十个已结束的站点日
  - generate_business_daily/weekly/monthly — 手动生成经营报表
  - generate_sku_profit — 手动生成 SKU 利润表
  - generate_inventory_turnover — 生成库存周转

成本计算 (2026-05-26 重构):
  所有 SKU 成本计算统一通过 profit_calculator:
    - get_unit_costs(cursor, seller_sku, exchange_rate) -> UnitCostBreakdown
    - calculate_profit(sales, qty, unit_costs, ad_cost, refund) -> ProfitResult
"""
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

from services.mysql_service import get_db_connection
from services.profit_calculator import (
    get_exchange_rate,
    get_unit_costs,
)
from services.notification_dispatcher import fire

from services import selling_prices
from services.business_reports import calendar, checks
from services.amazon_finance.orders.fees import fee_quote
from services.selling_prices import repository as price_repository


def _log_generation_start(report_type, period, shop_id=0):
    """
    记录生成开始

    简介: 向 report_generation_log 插入一条 running 状态记录，返回 log_id。
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                INSERT INTO report_generation_log (report_type, period, shop_id, status, started_at)
                VALUES (%s, %s, %s, 'running', NOW())
            """, (report_type, period, shop_id))
            log_id = cursor.lastrowid
        conn.commit()
        return log_id
    except Exception:
        conn.rollback()
        return None
    finally:
        conn.close()


def _log_generation_end(log_id, status, affected_rows=0, error_message=None):
    """
    记录生成结束

    简介: 更新 report_generation_log 的状态、完成时间和影响行数。
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                UPDATE report_generation_log
                SET status = %s, completed_at = NOW(), affected_rows = %s, error_message = %s
                WHERE id = %s
            """, (status, affected_rows, error_message, log_id))
        conn.commit()
    except Exception:
        conn.rollback()
    finally:
        conn.close()


# ==================== 1. 经营报表生成 ====================


def _get_active_shops(cursor, shop_id=None):
    """获取活跃店铺 ID 列表"""
    if shop_id is not None:
        cursor.execute("SELECT id FROM amazon_shops WHERE id = %s AND status = 1", (shop_id,))
    else:
        cursor.execute("SELECT id FROM amazon_shops WHERE status = 1")
    return [r['id'] for r in cursor.fetchall()]


def _shop_products(cursor, sid, sku=None):
    # 全局商品字典只补本店在售及历史 Listing，避免把其他店的无销量商品写入本店。
    cursor.execute("""SELECT p.asin,p.seller_sku AS sku,p.product_name FROM products p
        WHERE p.status=1 AND p.asin IS NOT NULL AND p.asin<>''
        AND EXISTS (SELECT 1 FROM amazon_listings l WHERE l.shop_id=%s
            AND l.marketplace_id='ATVPDKIKX0DER' AND BINARY l.sku=p.seller_sku AND BINARY l.asin=p.asin)
        AND (%s IS NULL OR p.seller_sku=%s)""",(sid,sku,sku))
    return list(cursor.fetchall())


def _estimated_selling_fees(cursor, sid, sku, quantity, sales):
    """统一原有未结算FBA/佣金估算，不改变费率优先级或成本公式。"""
    if not quantity:
        return Decimal(0), Decimal(0)
    row = fee_quote(cursor,sid,sku)
    fba = Decimal(str(row['real_fba_fee'] or row['fba_fee'] or 0)) if row else Decimal(0)
    rate = Decimal(str(row['real_commission_rate'] or row['commission_rate'] or '.15')) if row else Decimal('.15')
    return fba * quantity, (sales * rate).quantize(Decimal('.01'))


def _generate_priced_daily(cursor, sid, report_date, exchange_rate, priced):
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
        costs = get_unit_costs(cursor, sku, exchange_rate, shop_id=sid)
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
    if priced['pricing_warnings']['missing_prices'] or priced['refunds'].get(None) or not priced['ads_ready']:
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


def generate_sku_profit(report_date, shop_id=None):
    """保留独立 SKU 重算入口，与经营日报使用相同写入逻辑。"""
    return _generate_order_reports(report_date, shop_id, business=False)


def write_order_day(conn, cursor, sid, report_date):
    """单店单日核算，不提交。常规任务与停写期间离线重建共用。"""
    priced = selling_prices.day_data(sid, report_date, connection=conn)
    counts = {}
    rate = get_exchange_rate(cursor)
    daily = _generate_priced_daily(cursor, sid, report_date, rate, priced)
    if priced['order_count'] or daily['ad_cost']:
        _upsert_daily_report(cursor, sid, report_date, daily)
    else:
        cursor.execute("""DELETE FROM report_business
            WHERE shop_id=%s AND report_type='daily' AND report_date=%s""", (sid, report_date))
    counts['business_daily'] = cursor.rowcount
    checks.save(cursor, report_date, priced, daily)
    counts['sku_profit'] = _write_sku_profit(cursor, sid, report_date, rate, priced)
    checks.validate_skus(cursor,sid,report_date,daily,priced['refunds'].get(None,0))
    return counts, priced['pricing_warnings']


def _generate_order_reports(report_date, shop_id, *, business):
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
                logs['business_daily'] = _log_generation_start('business_daily', report_date, sid)
                logs['sku_profit'] = _log_generation_start('sku_profit', report_date, sid)
                with conn.cursor() as cursor:
                    counts, warnings[sid] = write_order_day(conn, cursor, sid, report_date)
                conn.commit()
                affected += counts['business_daily' if business else 'sku_profit']
                sku_affected += counts['sku_profit']
            except Exception as exc:
                conn.rollback()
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


def _write_sku_profit(cursor, sid, report_date, exchange_rate, priced):
    """使用调用方的取价与事务。店铺级退款差额不得按销售额摊回无关 SKU。"""
    total_affected = 0
    sku_settled_qty = priced['financial_qty']
    sku_sales_from_finance = priced['financial_sales']
    sku_fees = priced['fees']
    unsettled_sales_map = priced['unfinished']

    # 产品档案为全局表，订单归属以本店实际商品为准。
    all_products = _shop_products(cursor,sid)
    known = {r['sku']:r for r in all_products}
    if len(known) != len(all_products):
        raise selling_prices.PriceUnavailable('duplicate_report_product_sku')
    for line, _, _ in priced['results']:
        sku = line['seller_sku']
        if not sku or not line['asin']:
            raise selling_prices.PriceUnavailable('report_order_product_missing')
        if sku in known and known[sku]['asin'] != line['asin']:
            raise selling_prices.PriceUnavailable('report_product_asin_mismatch')
        if sku not in known:
            product = {'sku':sku, 'asin':line['asin'], 'product_name':''}
            known[sku] = product
            all_products.append(product)

    # sku_profit 的唯一键为店铺、ASIN、日期，不能让另一店的无销量 SKU 覆盖本店行。
    sold = set(sku_settled_qty) | set(unsettled_sales_map)
    by_asin = {}
    for product in all_products:
        asin = product['asin']
        previous = by_asin.get(asin)
        if previous and previous['sku'] in sold and product['sku'] in sold:
            raise selling_prices.PriceUnavailable('multiple_sold_skus_for_report_asin')
        if not previous or product['sku'] in sold:
            by_asin[asin] = product

    # 预聚合广告数据（按 advertised_asin，含花费/归因销售额/归因订单数）
    cursor.execute("""
        SELECT advertised_asin AS asin,
               COALESCE(SUM(cost), 0) AS ad_cost,
               COALESCE(SUM(sales_7d), 0) AS ad_sales,
               COALESCE(SUM(purchases_7d), 0) AS ad_orders
        FROM amazon_ads_raw_reports
        WHERE shop_id = %s AND report_date = %s AND report_type = 'spAdvertisedProduct'
        GROUP BY advertised_asin
    """, (sid, report_date))
    ad_map = {}
    for r in cursor.fetchall():
        ad_map[r['asin']] = {
            'ad_cost': float(r['ad_cost'] or 0),
            'ad_sales': float(r['ad_sales'] or 0),
            'ad_orders': int(r['ad_orders'] or 0),
        }

    # 已取消且商品已下架的历史行也要撤下，防止残留利润。
    keep = tuple(k for k,v in by_asin.items() if k and v['sku'])
    if keep:
        cursor.execute('DELETE FROM sku_profit WHERE shop_id=%s AND report_date=%s AND asin NOT IN %s',
                       (sid,report_date,keep))
    elif priced['order_count']:
        raise ValueError('存在订单但未匹配商品')
    else:
        cursor.execute('DELETE FROM sku_profit WHERE shop_id=%s AND report_date=%s',(sid,report_date))
    for prod in by_asin.values():
        asin = prod['asin'] or ''
        sku = prod['sku'] or ''
        product_name = prod.get('product_name') or ''
        if not asin or not sku:
            continue

        # 销售数据 — 统一成交价入口，按SKU取实际及暂估商品净额
        unsettled = unsettled_sales_map.get(sku, {'qty': 0, 'fee_estimate_qty': 0, 'sales': 0.0})
        unsettled_qty = unsettled['qty']
        unsettled_sales_amount = Decimal(str(unsettled['sales']))

        fin_sales = sku_sales_from_finance.get(sku, 0)
        sales_amount = Decimal(str(fin_sales)) + unsettled_sales_amount

        # 总销量用 SKU 维度（与 fba_fees/platform_fees/sales_amount 口径一致）
        total_qty = sku_settled_qty.get(sku, 0) + unsettled_qty

        priced_qty = total_qty - priced['pricing_warnings']['missing_prices'].get(sku, 0)
        avg_price = sales_amount / priced_qty if priced_qty > 0 else Decimal(0)

        # 广告数据
        ad_data = ad_map.get(asin, {})
        ad_cost = Decimal(str(ad_data.get('ad_cost', 0)))
        ad_sales = Decimal(str(ad_data.get('ad_sales', 0)))
        ad_orders = int(ad_data.get('ad_orders', 0))
        ad_acos = (ad_cost / ad_sales) if ad_sales > 0 else Decimal('0')

        # 成本
        unit_costs = get_unit_costs(cursor, sku, exchange_rate, shop_id=sid)
        if not product_name:
            product_name = unit_costs.product_name or ''

        # FBA + 佣金 = Finances 已结算真实费用 + amazon_product_fees 未结算估算
        #   与 report_business 口径完全一致
        fin_fba = Decimal(str(sku_fees.get(sku, {}).get('fba', 0)))
        fin_comm = Decimal(str(sku_fees.get(sku, {}).get('commission', 0)))
        if unsettled_qty > 0:
            extra_fba, extra_commission = priced['estimated_fees'][sku]
            fba_fees = fin_fba + extra_fba
            platform_fees = fin_comm + extra_commission
        else:
            # 已确认的零费用不再按报价二次估算。
            fba_fees,platform_fees = fin_fba,fin_comm

        refund_amount = priced['refunds'].get(sku,Decimal(0))

        # 产品成本 + 头程 — 使用精确单件成本 × 销量（SKU维度）
        product_cost = (unit_costs.purchase_cost_usd * total_qty).quantize(Decimal('0.01'))
        headway_cost = (unit_costs.headway_cost_usd * total_qty).quantize(Decimal('0.01'))
        total_cost = product_cost + headway_cost + fba_fees + platform_fees + ad_cost + refund_amount
        gross_profit = sales_amount - total_cost
        net_profit = gross_profit
        profit_margin = (net_profit / sales_amount) if sales_amount > 0 else Decimal('0')
        other_fees = Decimal('0')

        cursor.execute("""
            INSERT INTO sku_profit (
                shop_id, asin, sku, product_name, report_date,
                sales_qty, sales_amount, avg_selling_price,
                product_cost, fba_fees, ad_cost, headway_cost, platform_fees,
                refund_amount, other_fees,
                gross_profit, net_profit, profit_margin,
                ad_sales, ad_orders, ad_acos
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                sku = VALUES(sku),
                product_name = VALUES(product_name),
                sales_qty = VALUES(sales_qty),
                sales_amount = VALUES(sales_amount),
                avg_selling_price = VALUES(avg_selling_price),
                product_cost = VALUES(product_cost),
                fba_fees = VALUES(fba_fees),
                ad_cost = VALUES(ad_cost),
                headway_cost = VALUES(headway_cost),
                platform_fees = VALUES(platform_fees),
                refund_amount = VALUES(refund_amount),
                other_fees = VALUES(other_fees),
                gross_profit = VALUES(gross_profit),
                net_profit = VALUES(net_profit),
                profit_margin = VALUES(profit_margin),
                ad_sales = VALUES(ad_sales),
                ad_orders = VALUES(ad_orders),
                ad_acos = VALUES(ad_acos),
                updated_at = NOW()
        """, (
            sid, asin, sku, product_name, report_date,
            total_qty, float(sales_amount), float(avg_price),
            float(product_cost), float(fba_fees), float(ad_cost),
            float(headway_cost), float(platform_fees),
            float(refund_amount), float(other_fees),
            float(gross_profit), float(net_profit), float(profit_margin),
            float(ad_sales), ad_orders, float(ad_acos)
        ))
        total_affected += 1
    return total_affected


# ==================== 2.5 SKU 销售数据汇总 ====================


def generate_sku_sales(report_date, shop_id=None, sku_filter=None):
    """
    生成 SKU 销售数据汇总报表 (v2)

    简介: 从各数据源汇总每个 SKU 的库存、多窗口销量（总/广告/自然）、
          广告销售额/自然销售额、多窗口广告花费/CPC/CVR/ACOS/TACOS、
          售价/促销价、多窗口利润及利润率。

    参数:
        report_date: 'YYYY-MM-DD'  报告生成日期（美国站已结束日）
        shop_id:     None=所有店铺, int=指定店铺
        sku_filter:  None=所有SKU, 'XXX'=仅生成指定SKU
    """
    report_type = 'sku_sales'
    period = report_date

    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            if shop_id is not None:
                cursor.execute("SELECT id FROM amazon_shops WHERE id = %s AND status = 1", (shop_id,))
            else:
                cursor.execute("SELECT id FROM amazon_shops WHERE status = 1")
            shops = [r['id'] for r in cursor.fetchall()]

        exchange_rate = None
        total_affected = 0
        source_dates = {}
        failures = []

        for sid in shops:
            log_id = _log_generation_start(report_type, period, sid)
            try:
                with conn.cursor() as cursor:
                    if exchange_rate is None:
                        exchange_rate = get_exchange_rate(cursor)

                    # 数据窗口终点: report_business 最新已生成日期（确保数据完整）
                    cursor.execute(
                        "SELECT MAX(report_date) AS latest FROM report_business WHERE report_type='daily' AND shop_id=%s AND report_date<=%s",
                        (sid,calendar.closed_day()))
                    row = cursor.fetchone()
                    data_end = row['latest'] if row and row['latest'] else None
                    if not data_end:
                        raise ValueError('尚无已生成的经营日报')

                    windows = {
                        '1d':  (data_end, data_end),
                        '3d':  (data_end - timedelta(days=2), data_end),
                        '7d':  (data_end - timedelta(days=6), data_end),
                        '14d': (data_end - timedelta(days=13), data_end),
                        '30d': (data_end - timedelta(days=29), data_end),
                    }
                    window_keys = ['1d', '3d', '7d', '14d', '30d']

                    # ---- 1. 活跃 SKU 列表 ----
                    products = _shop_products(cursor,sid,sku_filter)

                    # ---- 2. 库存 ----
                    cursor.execute("SELECT seller_sku, fulfillable_quantity FROM amazon_inventory WHERE shop_id = %s", (sid,))
                    inventory_map = {r['seller_sku']: int(r['fulfillable_quantity'] or 0) for r in cursor.fetchall()}

                    # ---- 3. 统一当前普通买家基础价与活动暂估价；未知保留NULL ----
                    account = price_repository.scope(cursor, sid)
                    pricing_map = {}
                    for product in products:
                        result = selling_prices.current(cursor, sid, account[1], product['sku'], product['asin'])
                        valid = result['status'] == 'estimated'
                        pricing_map[product['sku']] = {
                            'sell_price': result['evidence'].get('base_price') if valid else None,
                            'promo_price': result['unit_price'] if valid and result['source'] != 'listing' else None,
                        }

                    # ---- 4. 总销量 qty (5窗口) ----
                    cursor.execute("""
                        SELECT sku,
                               SUM(CASE WHEN report_date=%s THEN sales_qty ELSE 0 END) AS s1,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_qty ELSE 0 END) AS s3,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_qty ELSE 0 END) AS s7,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_qty ELSE 0 END) AS s14,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_qty ELSE 0 END) AS s30
                        FROM sku_profit WHERE shop_id=%s AND report_date BETWEEN %s AND %s
                        GROUP BY sku
                    """, (
                        str(data_end),
                        str(windows['3d'][0]), str(windows['3d'][1]),
                        str(windows['7d'][0]), str(windows['7d'][1]),
                        str(windows['14d'][0]), str(windows['14d'][1]),
                        str(windows['30d'][0]), str(windows['30d'][1]),
                        sid, str(windows['30d'][0]), str(windows['30d'][1]),
                    ))
                    sales_map = {}
                    for r in cursor.fetchall():
                        sales_map[r['sku']] = {
                            's1': int(r['s1'] or 0), 's3': int(r['s3'] or 0),
                            's7': int(r['s7'] or 0), 's14': int(r['s14'] or 0),
                            's30': int(r['s30'] or 0),
                        }

                    # ---- 5. 广告数据 (5窗口: cost, purchases_7d, sales_7d, clicks) ----
                    cursor.execute("""
                        SELECT advertised_sku AS sku,
                               SUM(CASE WHEN report_date = %s THEN cost ELSE 0 END) AS c1,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN cost ELSE 0 END) AS c3,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN cost ELSE 0 END) AS c7,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN cost ELSE 0 END) AS c14,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN cost ELSE 0 END) AS c30,
                               SUM(CASE WHEN report_date = %s THEN purchases_7d ELSE 0 END) AS pur1,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN purchases_7d ELSE 0 END) AS pur3,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN purchases_7d ELSE 0 END) AS pur7,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN purchases_7d ELSE 0 END) AS pur14,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN purchases_7d ELSE 0 END) AS pur30,
                               SUM(CASE WHEN report_date = %s THEN sales_7d ELSE 0 END) AS rev1,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_7d ELSE 0 END) AS rev3,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_7d ELSE 0 END) AS rev7,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_7d ELSE 0 END) AS rev14,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_7d ELSE 0 END) AS rev30,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN clicks ELSE 0 END) AS clk7
                        FROM amazon_ads_raw_reports
                        WHERE shop_id = %s AND report_type = 'spAdvertisedProduct'
                          AND report_date BETWEEN %s AND %s
                        GROUP BY advertised_sku
                    """, (
                        str(data_end),
                        str(windows['3d'][0]), str(windows['3d'][1]),
                        str(windows['7d'][0]), str(windows['7d'][1]),
                        str(windows['14d'][0]), str(windows['14d'][1]),
                        str(windows['30d'][0]), str(windows['30d'][1]),
                        str(data_end),
                        str(windows['3d'][0]), str(windows['3d'][1]),
                        str(windows['7d'][0]), str(windows['7d'][1]),
                        str(windows['14d'][0]), str(windows['14d'][1]),
                        str(windows['30d'][0]), str(windows['30d'][1]),
                        str(data_end),
                        str(windows['3d'][0]), str(windows['3d'][1]),
                        str(windows['7d'][0]), str(windows['7d'][1]),
                        str(windows['14d'][0]), str(windows['14d'][1]),
                        str(windows['30d'][0]), str(windows['30d'][1]),
                        str(windows['7d'][0]), str(windows['7d'][1]),
                        sid, str(windows['30d'][0]), str(data_end),
                    ))
                    ad_map = {}
                    for r in cursor.fetchall():
                        clk7 = int(r['clk7'] or 0)
                        ad_map[r['sku']] = {
                            'c1': r['c1'], 'c3': r['c3'], 'c7': r['c7'], 'c14': r['c14'], 'c30': r['c30'],
                            'pur1': int(r['pur1'] or 0), 'pur3': int(r['pur3'] or 0),
                            'pur7': int(r['pur7'] or 0), 'pur14': int(r['pur14'] or 0),
                            'pur30': int(r['pur30'] or 0),
                            'rev1': r['rev1'], 'rev3': r['rev3'], 'rev7': r['rev7'],
                            'rev14': r['rev14'], 'rev30': r['rev30'],
                            'clk7': clk7,
                        }

                    # ---- 6. 利润 + 总销售额 (从 sku_profit, 5窗口) ----
                    cursor.execute("""
                        SELECT sku,
                               SUM(CASE WHEN report_date = %s THEN gross_profit ELSE 0 END) AS p1,
                               SUM(CASE WHEN report_date = %s THEN sales_amount ELSE 0 END) AS a1,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN gross_profit ELSE 0 END) AS p3,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_amount ELSE 0 END) AS a3,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN gross_profit ELSE 0 END) AS p7,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_amount ELSE 0 END) AS a7,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN gross_profit ELSE 0 END) AS p14,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_amount ELSE 0 END) AS a14,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN gross_profit ELSE 0 END) AS p30,
                               SUM(CASE WHEN report_date BETWEEN %s AND %s THEN sales_amount ELSE 0 END) AS a30
                        FROM sku_profit
                        WHERE shop_id = %s AND report_date BETWEEN %s AND %s
                        GROUP BY sku
                    """, (
                        str(data_end), str(data_end),
                        str(windows['3d'][0]), str(windows['3d'][1]),
                        str(windows['3d'][0]), str(windows['3d'][1]),
                        str(windows['7d'][0]), str(windows['7d'][1]),
                        str(windows['7d'][0]), str(windows['7d'][1]),
                        str(windows['14d'][0]), str(windows['14d'][1]),
                        str(windows['14d'][0]), str(windows['14d'][1]),
                        str(windows['30d'][0]), str(windows['30d'][1]),
                        str(windows['30d'][0]), str(windows['30d'][1]),
                        sid, str(windows['30d'][0]), str(data_end),
                    ))
                    profit_map = {}
                    for r in cursor.fetchall():
                        profit_map[r['sku']] = {k: r[k] for k in ['p1','a1','p3','a3','p7','a7','p14','a14','p30','a30']}

                    # ---- 7. 逐 SKU 写入 ----
                    cols = (
                        "shop_id, sku, asin, product_name, report_date, stock, "
                        "total_revenue_1d, total_revenue_3d, total_revenue_7d, total_revenue_14d, total_revenue_30d, "
                        "sales_1d, sales_3d, sales_7d, sales_14d, sales_30d, "
                        "sales_ad_1d, sales_ad_3d, sales_ad_7d, sales_ad_14d, sales_ad_30d, "
                        "sales_natural_1d, sales_natural_3d, sales_natural_7d, sales_natural_14d, sales_natural_30d, "
                        "ad_revenue_1d, ad_revenue_3d, ad_revenue_7d, ad_revenue_14d, ad_revenue_30d, "
                        "natural_revenue_1d, natural_revenue_3d, natural_revenue_7d, natural_revenue_14d, natural_revenue_30d, "
                        "ad_cost_1d, ad_cost_3d, ad_cost_7d, ad_cost_14d, ad_cost_30d, "
                        "cpc, cvr, acos, tacos, "
                        "sell_price, promo_price, "
                        "profit_1d, profit_rate_1d, profit_3d, profit_rate_3d, "
                        "profit_7d, profit_rate_7d, profit_14d, profit_rate_14d, "
                        "profit_30d, profit_rate_30d"
                    )
                    update_clause = ", ".join(
                        f"{c.split()[0]} = VALUES({c.split()[0]})" for c in cols.split(", ") if c.strip() not in (
                            "shop_id", "sku", "asin", "product_name", "report_date", "created_at")
                    )

                    base = Decimal('0')
                    for prod in products:
                        sku = prod['sku'] or ''
                        asin = prod['asin'] or ''
                        pname = prod.get('product_name') or ''
                        if not sku:
                            continue

                        s = sales_map.get(sku, {'s1':0,'s3':0,'s7':0,'s14':0,'s30':0})
                        a = ad_map.get(sku, {'c1':base,'c3':base,'c7':base,'c14':base,'c30':base,
                                              'pur1':0,'pur3':0,'pur7':0,'pur14':0,'pur30':0,
                                              'rev1':base,'rev3':base,'rev7':base,'rev14':base,'rev30':base,
                                              'clk7':0})
                        p = profit_map.get(sku, {'p1':base,'a1':base,'p3':base,'a3':base,'p7':base,'a7':base,
                                                  'p14':base,'a14':base,'p30':base,'a30':base})
                        pr = pricing_map.get(sku, {'sell_price': None, 'promo_price': None})

                        # 计算值
                        d = lambda v: Decimal(str(v or 0))
                        clk7 = int(a['clk7'] or 0)
                        cpc   = (d(a['c7']) / clk7).quantize(Decimal('0.0001')) if clk7 > 0 else base
                        cvr   = (d(a['pur7']) / clk7).quantize(Decimal('0.0001')) if clk7 > 0 else base
                        acos  = (d(a['c7']) / d(a['rev7'])).quantize(Decimal('0.0001')) if d(a['rev7']) > 0 else base
                        tacos = (d(a['c7']) / d(p['a7'])).quantize(Decimal('0.0001')) if d(p['a7']) > 0 else base

                        def adv(w, k): return d(a[k + w])
                        def pval(w, k): return d(p[k + w])

                        vals = (
                            sid, sku, asin, pname, str(data_end), inventory_map.get(sku, 0),
                            float(d(p['a1'])), float(d(p['a3'])), float(d(p['a7'])), float(d(p['a14'])), float(d(p['a30'])),
                            s['s1'], s['s3'], s['s7'], s['s14'], s['s30'],
                            int(a['pur1'] or 0), int(a['pur3'] or 0), int(a['pur7'] or 0), int(a['pur14'] or 0), int(a['pur30'] or 0),
                            s['s1'] - int(a['pur1'] or 0), s['s3'] - int(a['pur3'] or 0),
                            s['s7'] - int(a['pur7'] or 0), s['s14'] - int(a['pur14'] or 0), s['s30'] - int(a['pur30'] or 0),
                            float(d(a['rev1'])), float(d(a['rev3'])), float(d(a['rev7'])), float(d(a['rev14'])), float(d(a['rev30'])),
                            float(d(p['a1']) - d(a['rev1'])), float(d(p['a3']) - d(a['rev3'])),
                            float(d(p['a7']) - d(a['rev7'])), float(d(p['a14']) - d(a['rev14'])), float(d(p['a30']) - d(a['rev30'])),
                            float(d(a['c1'])), float(d(a['c3'])), float(d(a['c7'])), float(d(a['c14'])), float(d(a['c30'])),
                            float(cpc), float(cvr), float(acos), float(tacos),
                            float(pr['sell_price']) if pr['sell_price'] is not None else None,
                            float(pr['promo_price']) if pr['promo_price'] is not None else None,
                            float(pval('1','p')), float(pval('1','p') / d(p['a1']) if d(p['a1']) > 0 else base),
                            float(pval('3','p')), float(pval('3','p') / d(p['a3']) if d(p['a3']) > 0 else base),
                            float(pval('7','p')), float(pval('7','p') / d(p['a7']) if d(p['a7']) > 0 else base),
                            float(pval('14','p')), float(pval('14','p') / d(p['a14']) if d(p['a14']) > 0 else base),
                            float(pval('30','p')), float(pval('30','p') / d(p['a30']) if d(p['a30']) > 0 else base),
                        )

                        # 构建 SQL (55个值)
                        placeholders = ', '.join(['%s'] * len(vals))
                        cursor.execute(
                            f"INSERT INTO report_sku_sales ({cols}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {update_clause}, updated_at = NOW()",
                            vals
                        )
                        total_affected += 1

                conn.commit()
                source_dates[sid] = str(data_end)
                if log_id:
                    _log_generation_end(log_id, 'success', total_affected)
            except Exception as e:
                conn.rollback()
                if log_id:
                    _log_generation_end(log_id, 'failed', 0, str(e)[:500])
                if len(shops)==1:
                    raise
                failures.append(str(sid))

        if failures:
            raise RuntimeError('部分店铺销售汇总失败，详见报表日志 '+', '.join(failures))
        return {"status": "success", "affected_rows": total_affected, "shops_processed": len(shops),
                "source_dates": source_dates}
    finally:
        conn.close()


# ==================== 3. 库存周转生成 ====================

def generate_inventory_turnover(shop_id=None):
    """
    生成库存周转数据

    简介: 基于当前 FBA 库存 + 近 7 天销售速度，计算每个 SKU 的周转天数、状态和建议补货量。
    周转天数不足45天时通过企业微信发送预警通知。

    详细:
      - 数据源: amazon_inventory（库存）+ amazon_orders（销售速度）
      - 周转天数 = 当前库存 / (近7天销量 / 7)
      - 状态: normal / slow 滞销 / out_of_stock 缺货 / warning 预警
      - 幂等: ON DUPLICATE KEY UPDATE
    """
    report_type = 'inventory_turnover'
    period = datetime.now().strftime('%Y-%m-%d')

    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            if shop_id is not None:
                cursor.execute("SELECT id FROM amazon_shops WHERE id = %s AND status = 1", (shop_id,))
            else:
                cursor.execute("SELECT id FROM amazon_shops WHERE status = 1")
            shops = [r['id'] for r in cursor.fetchall()]

        exchange_rate = None
        total_affected = 0

        for sid in shops:
            log_id = _log_generation_start(report_type, period, sid)
            try:
                with conn.cursor() as cursor:
                    if exchange_rate is None:
                        exchange_rate = get_exchange_rate(cursor)

                    # 1. 获取当前库存（product_name 优先取 products 表）
                    cursor.execute("""
                        SELECT
                            ai.seller_sku AS sku,
                            ai.asin,
                            COALESCE(p.product_name, ai.product_name, '') AS product_name,
                            ai.fulfillable_quantity AS current_stock,
                            ai.inbound_working_quantity,
                            ai.inbound_shipped_quantity,
                            ai.inbound_receiving_quantity
                        FROM amazon_inventory ai
                        LEFT JOIN products p ON p.seller_sku = ai.seller_sku AND p.status = 1
                        WHERE ai.shop_id = %s
                    """, (sid,))
                    inv_rows = cursor.fetchall()

                    # 2. 近30天销售速度
                    cursor.execute("""
                        SELECT
                            oi.seller_sku AS sku,
                            SUM(oi.quantity_shipped) AS sales_30d,
                            MAX(DATE(o.purchase_date)) AS last_sale_date,
                            COUNT(DISTINCT DATE(o.purchase_date)) AS sale_days
                        FROM amazon_orders o
                        JOIN amazon_order_items oi
                            ON o.amazon_order_id = oi.amazon_order_id AND o.shop_id = oi.shop_id
                        WHERE o.shop_id = %s
                          AND o.purchase_date >= DATE_SUB(CURDATE(), INTERVAL 30 DAY)
                          AND o.order_status NOT IN ('Canceled', 'PendingAvailability')
                        GROUP BY oi.seller_sku
                    """, (sid,))
                    sales_map = {}
                    for r in cursor.fetchall():
                        sales_map[r['sku']] = r

                    # 3. 近7天销量
                    cursor.execute("""
                        SELECT
                            oi.seller_sku AS sku,
                            SUM(oi.quantity_shipped) AS sales_7d
                        FROM amazon_orders o
                        JOIN amazon_order_items oi
                            ON o.amazon_order_id = oi.amazon_order_id AND o.shop_id = oi.shop_id
                        WHERE o.shop_id = %s
                          AND o.purchase_date >= DATE_SUB(CURDATE(), INTERVAL 7 DAY)
                          AND o.order_status NOT IN ('Canceled', 'PendingAvailability')
                        GROUP BY oi.seller_sku
                    """, (sid,))
                    sales_7d_map = {r['sku']: r['sales_7d'] for r in cursor.fetchall()}

                    alert_warnings = []

                    for inv in inv_rows:
                        sku = inv['sku']
                        asin = inv['asin'] or ''
                        product_name = inv['product_name'] or ''
                        current_stock = int(inv['current_stock'] or 0)
                        inbound_qty = (
                            int(inv['inbound_working_quantity'] or 0) +
                            int(inv['inbound_shipped_quantity'] or 0) +
                            int(inv['inbound_receiving_quantity'] or 0)
                        )
                        total_available = current_stock + inbound_qty

                        sales_30d = int(sales_map.get(sku, {}).get('sales_30d') or 0)
                        sales_7d = int(sales_7d_map.get(sku, 0) or 0)
                        avg_daily_sales = Decimal(str(sales_7d)) / Decimal('7') if sales_7d > 0 else Decimal('0')

                        last_sale_date = sales_map.get(sku, {}).get('last_sale_date')
                        if last_sale_date:
                            if isinstance(last_sale_date, str):
                                last_sale_date = datetime.strptime(last_sale_date, '%Y-%m-%d').date()
                            days_without_sale = (datetime.now().date() - last_sale_date).days
                        else:
                            days_without_sale = 999

                        if avg_daily_sales > 0:
                            turnover_days = int((Decimal(str(current_stock)) / avg_daily_sales).to_integral_value(rounding=ROUND_HALF_UP))
                            turnover_days_available = int((Decimal(str(total_available)) / avg_daily_sales).to_integral_value(rounding=ROUND_HALF_UP))
                        else:
                            turnover_days = 9999
                            turnover_days_available = 9999

                        # 预警判断: 可售+在途 周转不足45天才通知（已补货但未到货的 SKU 不再重复预警）
                        if turnover_days_available < 45 and total_available > 0:
                            alert_warnings.append({
                                'sku': sku,
                                'product_name': product_name or sku,
                                'turnover_days': turnover_days_available,
                                'sales_7d': sales_7d,
                                'current_stock': current_stock,
                                'inbound_qty': inbound_qty,
                                'total_available': total_available,
                            })

                        # 状态判断
                        if current_stock == 0 and days_without_sale >= 30:
                            stock_status = 'out_of_stock'
                        elif turnover_days > 90 or days_without_sale >= 30:
                            stock_status = 'slow'
                        elif turnover_days < 40 and current_stock > 0:
                            stock_status = 'warning'
                        else:
                            stock_status = 'normal'

                        # 建议补货 = max(0, 日均销量 * 60 - 总可用)
                        suggested = max(0, int((avg_daily_sales * Decimal('60') - Decimal(str(total_available))).to_integral_value(rounding=ROUND_HALF_UP)))

                        # 单位成本（统一入口，2026-05-26 重构）
                        unit_costs = get_unit_costs(cursor, sku, exchange_rate, shop_id=sid)
                        unit_cost = unit_costs.purchase_cost_usd + unit_costs.headway_cost_usd

                        inventory_value = unit_cost * Decimal(str(current_stock))

                        cursor.execute("""
                            INSERT INTO inventory_turnover (
                                shop_id, sku, asin, product_name,
                                current_stock, inbound_qty, total_available,
                                avg_daily_sales, sales_7d, sales_30d, turnover_days,
                                stock_status, last_sale_date, days_without_sale, suggested_replenish,
                                unit_cost, inventory_value
                            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                            ON DUPLICATE KEY UPDATE
                                asin = VALUES(asin),
                                product_name = VALUES(product_name),
                                current_stock = VALUES(current_stock),
                                inbound_qty = VALUES(inbound_qty),
                                total_available = VALUES(total_available),
                                avg_daily_sales = VALUES(avg_daily_sales),
                                sales_7d = VALUES(sales_7d),
                                sales_30d = VALUES(sales_30d),
                                turnover_days = VALUES(turnover_days),
                                stock_status = VALUES(stock_status),
                                last_sale_date = VALUES(last_sale_date),
                                days_without_sale = VALUES(days_without_sale),
                                suggested_replenish = VALUES(suggested_replenish),
                                unit_cost = VALUES(unit_cost),
                                inventory_value = VALUES(inventory_value),
                                updated_at = NOW()
                        """, (
                            sid, sku, asin, product_name,
                            current_stock, inbound_qty, total_available,
                            float(avg_daily_sales), sales_7d, sales_30d, turnover_days,
                            stock_status, last_sale_date, days_without_sale, suggested,
                            float(unit_cost), float(inventory_value)
                        ))
                        total_affected += 1

                if alert_warnings:
                    fire('inventory_turnover_warning',
                         shop_id=sid,
                         period=period,
                         warnings=alert_warnings)

                conn.commit()
                if log_id:
                    _log_generation_end(log_id, 'success', total_affected)
            except Exception as e:
                conn.rollback()
                if log_id:
                    _log_generation_end(log_id, 'failed', 0, str(e)[:500])
                raise

        return {"status": "success", "affected_rows": total_affected, "shops_processed": len(shops)}
    finally:
        conn.close()


# ==================== 4. 广告效果报表生成（新数据源: amazon_ads_raw_reports）====================


def _generate_advertising_from_raw(cursor, shop_id, report_type, report_date,
                                   report_week, report_month, date_start, date_end):
    """
    从 amazon_ads_raw_reports 聚合生成广告效果报表

    简介: 从 Ads API 全量宽表聚合 overall / campaign / ad_group / asin 四个维度。
          相比旧版 _generate_advertising_from_ads（依赖 amazon_ad_spend）：
            - 数据源更全：收录 spCampaigns/spAdGroups/spAdvertisedProduct/spTargeting/spSearchTerm 全部字段
            - 归因窗口完整：purchases_7d/14d/30d + sales_7d/14d/30d
            - 自动按 report_type 去重：每个维度只取对应报告类型，避免跨类型重复累加
    """
    total_affected = 0

    # 1. overall 维度 — 汇总 spCampaigns 报告（不含 spAdGroups 避免 double-count）
    cursor.execute("""
        SELECT
            COALESCE(SUM(impressions), 0) AS impressions,
            COALESCE(SUM(clicks), 0) AS clicks,
            COALESCE(SUM(cost), 0) AS ad_spend,
            COALESCE(SUM(purchases_7d), 0) AS orders_7d,
            COALESCE(SUM(purchases_30d), 0) AS orders_30d,
            COALESCE(SUM(sales_7d), 0) AS sales_7d,
            COALESCE(SUM(sales_30d), 0) AS sales_30d
        FROM amazon_ads_raw_reports
        WHERE shop_id = %s AND report_date BETWEEN %s AND %s
          AND report_type = 'spCampaigns'
    """, (shop_id, date_start, date_end))
    row = cursor.fetchone()
    if row and row['ad_spend'] is not None and float(row['ad_spend']) > 0:
        _insert_advertising_report(
            cursor, report_type, report_date, report_week, report_month,
            shop_id, 'overall', '', '', '', '', '', '',
            int(row['impressions'] or 0), int(row['clicks'] or 0), Decimal(str(row['ad_spend'] or 0)),
            int(row['orders_7d'] or 0), int(row['orders_30d'] or 0),
            Decimal(str(row['sales_7d'] or 0)), Decimal(str(row['sales_30d'] or 0))
        )
        total_affected += cursor.rowcount

    # 2. campaign 维度 — 从 spCampaigns 取
    cursor.execute("""
        SELECT
            campaign_id,
            MAX(campaign_name) AS campaign_name,
            COALESCE(SUM(impressions), 0) AS impressions,
            COALESCE(SUM(clicks), 0) AS clicks,
            COALESCE(SUM(cost), 0) AS ad_spend,
            COALESCE(SUM(purchases_7d), 0) AS orders_7d,
            COALESCE(SUM(purchases_30d), 0) AS orders_30d,
            COALESCE(SUM(sales_7d), 0) AS sales_7d,
            COALESCE(SUM(sales_30d), 0) AS sales_30d
        FROM amazon_ads_raw_reports
        WHERE shop_id = %s AND report_date BETWEEN %s AND %s
          AND report_type = 'spCampaigns' AND campaign_id != ''
        GROUP BY campaign_id
    """, (shop_id, date_start, date_end))
    for row in cursor.fetchall():
        _insert_advertising_report(
            cursor, report_type, report_date, report_week, report_month,
            shop_id, 'campaign', row['campaign_id'], row['campaign_name'] or '',
            '', '', '', '',
            int(row['impressions'] or 0), int(row['clicks'] or 0), Decimal(str(row['ad_spend'] or 0)),
            int(row['orders_7d'] or 0), int(row['orders_30d'] or 0),
            Decimal(str(row['sales_7d'] or 0)), Decimal(str(row['sales_30d'] or 0))
        )
        total_affected += cursor.rowcount

    # 3. ad_group 维度 — 从 spAdvertisedProduct 聚合 (含 adGroupId/adGroupName)
    cursor.execute("""
        SELECT
            campaign_id,
            MAX(campaign_name) AS campaign_name,
            ad_group_id,
            MAX(ad_group_name) AS ad_group_name,
            COALESCE(SUM(impressions), 0) AS impressions,
            COALESCE(SUM(clicks), 0) AS clicks,
            COALESCE(SUM(cost), 0) AS ad_spend,
            COALESCE(SUM(purchases_7d), 0) AS orders_7d,
            COALESCE(SUM(purchases_30d), 0) AS orders_30d,
            COALESCE(SUM(sales_7d), 0) AS sales_7d,
            COALESCE(SUM(sales_30d), 0) AS sales_30d
        FROM amazon_ads_raw_reports
        WHERE shop_id = %s AND report_date BETWEEN %s AND %s
          AND report_type = 'spAdvertisedProduct' AND ad_group_id != ''
        GROUP BY campaign_id, ad_group_id
    """, (shop_id, date_start, date_end))
    for row in cursor.fetchall():
        _insert_advertising_report(
            cursor, report_type, report_date, report_week, report_month,
            shop_id, 'ad_group', row['campaign_id'], row['campaign_name'] or '',
            row['ad_group_id'], row['ad_group_name'] or '', '', '',
            int(row['impressions'] or 0), int(row['clicks'] or 0), Decimal(str(row['ad_spend'] or 0)),
            int(row['orders_7d'] or 0), int(row['orders_30d'] or 0),
            Decimal(str(row['sales_7d'] or 0)), Decimal(str(row['sales_30d'] or 0))
        )
        total_affected += cursor.rowcount

    # 4. asin 维度 — 从 spAdvertisedProduct 取（含 campaign_id + ad_group_id）
    cursor.execute("""
        SELECT
            campaign_id,
            MAX(campaign_name) AS campaign_name,
            ad_group_id,
            MAX(ad_group_name) AS ad_group_name,
            advertised_asin AS asin,
            MAX(advertised_sku) AS sku,
            COALESCE(SUM(impressions), 0) AS impressions,
            COALESCE(SUM(clicks), 0) AS clicks,
            COALESCE(SUM(cost), 0) AS ad_spend,
            COALESCE(SUM(purchases_7d), 0) AS orders_7d,
            COALESCE(SUM(purchases_30d), 0) AS orders_30d,
            COALESCE(SUM(sales_7d), 0) AS sales_7d,
            COALESCE(SUM(sales_30d), 0) AS sales_30d
        FROM amazon_ads_raw_reports
        WHERE shop_id = %s AND report_date BETWEEN %s AND %s
          AND report_type = 'spAdvertisedProduct' AND advertised_asin != ''
        GROUP BY campaign_id, ad_group_id, advertised_asin
    """, (shop_id, date_start, date_end))
    for row in cursor.fetchall():
        _insert_advertising_report(
            cursor, report_type, report_date, report_week, report_month,
            shop_id, 'asin', row['campaign_id'] or '', row['campaign_name'] or '',
            row['ad_group_id'] or '', row['ad_group_name'] or '', row['asin'], row['sku'] or '',
            int(row['impressions'] or 0), int(row['clicks'] or 0), Decimal(str(row['ad_spend'] or 0)),
            int(row['orders_7d'] or 0), int(row['orders_30d'] or 0),
            Decimal(str(row['sales_7d'] or 0)), Decimal(str(row['sales_30d'] or 0))
        )
        total_affected += cursor.rowcount

    return total_affected


def _calc_ad_metrics(impressions, clicks, ad_spend, sales_7d, sales_30d):
    """
    计算广告比率指标

    简介: 返回 CT/CPC/ACOS/ROAS（分母为 0 时返回 None）。
    """
    ctr = (Decimal(str(clicks)) / Decimal(str(impressions))) if impressions > 0 else None
    cpc = (Decimal(str(ad_spend)) / Decimal(str(clicks))) if clicks > 0 else None
    acos_7d = (Decimal(str(ad_spend)) / Decimal(str(sales_7d))) if sales_7d > 0 else None
    acos_30d = (Decimal(str(ad_spend)) / Decimal(str(sales_30d))) if sales_30d > 0 else None
    roas_7d = (Decimal(str(sales_7d)) / Decimal(str(ad_spend))) if ad_spend > 0 else None
    roas_30d = (Decimal(str(sales_30d)) / Decimal(str(ad_spend))) if ad_spend > 0 else None
    return {
        'ctr': float(ctr) if ctr is not None else None,
        'cpc': float(cpc) if cpc is not None else None,
        'acos_7d': float(acos_7d) if acos_7d is not None else None,
        'acos_30d': float(acos_30d) if acos_30d is not None else None,
        'roas_7d': float(roas_7d) if roas_7d is not None else None,
        'roas_30d': float(roas_30d) if roas_30d is not None else None,
    }


def _insert_advertising_report(cursor, report_type, report_date, report_week, report_month,
                                shop_id, dimension_type, campaign_id, campaign_name,
                                ad_group_id, ad_group_name, asin, sku,
                                impressions, clicks, ad_spend,
                                orders_7d, orders_30d, sales_7d, sales_30d):
    """
    插入/更新单条广告效果报表

    简介: 自动计算 CT/CPC/ACOS/ROAS 后写入 report_advertising，幂等。
    """
    metrics = _calc_ad_metrics(impressions, clicks, ad_spend, sales_7d, sales_30d)
    cursor.execute("""
        INSERT INTO report_advertising (
            shop_id, report_type, report_date, report_week, report_month,
            dimension_type, campaign_id, campaign_name, ad_group_id, ad_group_name,
            asin, sku, impressions, clicks, ad_spend,
            orders_7d, orders_30d, sales_7d, sales_30d,
            ctr, cpc, acos_7d, acos_30d, roas_7d, roas_30d
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            impressions = VALUES(impressions),
            clicks = VALUES(clicks),
            ad_spend = VALUES(ad_spend),
            orders_7d = VALUES(orders_7d),
            orders_30d = VALUES(orders_30d),
            sales_7d = VALUES(sales_7d),
            sales_30d = VALUES(sales_30d),
            ctr = VALUES(ctr),
            cpc = VALUES(cpc),
            acos_7d = VALUES(acos_7d),
            acos_30d = VALUES(acos_30d),
            roas_7d = VALUES(roas_7d),
            roas_30d = VALUES(roas_30d),
            campaign_name = VALUES(campaign_name),
            ad_group_name = VALUES(ad_group_name),
            sku = VALUES(sku),
            updated_at = NOW()
    """, (
        shop_id, report_type, report_date, report_week, report_month,
        dimension_type, campaign_id, campaign_name, ad_group_id, ad_group_name,
        asin, sku, impressions, clicks, ad_spend,
        orders_7d, orders_30d, sales_7d, sales_30d,
        metrics['ctr'], metrics['cpc'], metrics['acos_7d'], metrics['acos_30d'],
        metrics['roas_7d'], metrics['roas_30d']
    ))


def _generate_advertising_from_ads(cursor, shop_id, report_type, report_date,
                                   report_week, report_month, date_start, date_end):
    """
    从 amazon_ad_spend 聚合生成广告效果报表

    简介: 同步生成 overall / campaign / ad_group / asin 四个维度的广告数据。
    """
    total_affected = 0

    # 1. overall 维度
    cursor.execute("""
        SELECT
            COALESCE(SUM(impressions), 0) AS impressions,
            COALESCE(SUM(clicks), 0) AS clicks,
            COALESCE(SUM(ad_spend), 0) AS ad_spend,
            COALESCE(SUM(orders_7d), 0) AS orders_7d,
            COALESCE(SUM(orders_30d), 0) AS orders_30d,
            COALESCE(SUM(sales_7d), 0) AS sales_7d,
            COALESCE(SUM(sales_30d), 0) AS sales_30d
        FROM amazon_ads_raw_reports
        WHERE shop_id = %s AND date BETWEEN %s AND %s
    """, (shop_id, date_start, date_end))
    row = cursor.fetchone()
    if row and row['ad_spend'] is not None:
        _insert_advertising_report(
            cursor, report_type, report_date, report_week, report_month,
            shop_id, 'overall', '', '', '', '', '', '',
            int(row['impressions'] or 0), int(row['clicks'] or 0), Decimal(str(row['ad_spend'] or 0)),
            int(row['orders_7d'] or 0), int(row['orders_30d'] or 0),
            Decimal(str(row['sales_7d'] or 0)), Decimal(str(row['sales_30d'] or 0))
        )
        total_affected += cursor.rowcount

    # 2. campaign 维度
    cursor.execute("""
        SELECT
            campaign_id,
            MAX(campaign_name) AS campaign_name,
            COALESCE(SUM(impressions), 0) AS impressions,
            COALESCE(SUM(clicks), 0) AS clicks,
            COALESCE(SUM(ad_spend), 0) AS ad_spend,
            COALESCE(SUM(orders_7d), 0) AS orders_7d,
            COALESCE(SUM(orders_30d), 0) AS orders_30d,
            COALESCE(SUM(sales_7d), 0) AS sales_7d,
            COALESCE(SUM(sales_30d), 0) AS sales_30d
        FROM amazon_ads_raw_reports
        WHERE shop_id = %s AND date BETWEEN %s AND %s AND campaign_id != ''
        GROUP BY campaign_id
    """, (shop_id, date_start, date_end))
    for row in cursor.fetchall():
        _insert_advertising_report(
            cursor, report_type, report_date, report_week, report_month,
            shop_id, 'campaign', row['campaign_id'], row['campaign_name'] or '',
            '', '', '', '',
            int(row['impressions'] or 0), int(row['clicks'] or 0), Decimal(str(row['ad_spend'] or 0)),
            int(row['orders_7d'] or 0), int(row['orders_30d'] or 0),
            Decimal(str(row['sales_7d'] or 0)), Decimal(str(row['sales_30d'] or 0))
        )
        total_affected += cursor.rowcount

    # 3. ad_group 维度
    cursor.execute("""
        SELECT
            campaign_id,
            MAX(campaign_name) AS campaign_name,
            ad_group_id,
            MAX(ad_group_name) AS ad_group_name,
            COALESCE(SUM(impressions), 0) AS impressions,
            COALESCE(SUM(clicks), 0) AS clicks,
            COALESCE(SUM(ad_spend), 0) AS ad_spend,
            COALESCE(SUM(orders_7d), 0) AS orders_7d,
            COALESCE(SUM(orders_30d), 0) AS orders_30d,
            COALESCE(SUM(sales_7d), 0) AS sales_7d,
            COALESCE(SUM(sales_30d), 0) AS sales_30d
        FROM amazon_ads_raw_reports
        WHERE shop_id = %s AND date BETWEEN %s AND %s AND ad_group_id != ''
        GROUP BY campaign_id, ad_group_id
    """, (shop_id, date_start, date_end))
    for row in cursor.fetchall():
        _insert_advertising_report(
            cursor, report_type, report_date, report_week, report_month,
            shop_id, 'ad_group', row['campaign_id'], row['campaign_name'] or '',
            row['ad_group_id'], row['ad_group_name'] or '', '', '',
            int(row['impressions'] or 0), int(row['clicks'] or 0), Decimal(str(row['ad_spend'] or 0)),
            int(row['orders_7d'] or 0), int(row['orders_30d'] or 0),
            Decimal(str(row['sales_7d'] or 0)), Decimal(str(row['sales_30d'] or 0))
        )
        total_affected += cursor.rowcount

    # 4. asin 维度
    cursor.execute("""
        SELECT
            asin,
            MAX(sku) AS sku,
            COALESCE(SUM(impressions), 0) AS impressions,
            COALESCE(SUM(clicks), 0) AS clicks,
            COALESCE(SUM(ad_spend), 0) AS ad_spend,
            COALESCE(SUM(orders_7d), 0) AS orders_7d,
            COALESCE(SUM(orders_30d), 0) AS orders_30d,
            COALESCE(SUM(sales_7d), 0) AS sales_7d,
            COALESCE(SUM(sales_30d), 0) AS sales_30d
        FROM amazon_ads_raw_reports
        WHERE shop_id = %s AND date BETWEEN %s AND %s AND asin != ''
        GROUP BY asin
    """, (shop_id, date_start, date_end))
    for row in cursor.fetchall():
        _insert_advertising_report(
            cursor, report_type, report_date, report_week, report_month,
            shop_id, 'asin', '', '', '', '', row['asin'], row['sku'] or '',
            int(row['impressions'] or 0), int(row['clicks'] or 0), Decimal(str(row['ad_spend'] or 0)),
            int(row['orders_7d'] or 0), int(row['orders_30d'] or 0),
            Decimal(str(row['sales_7d'] or 0)), Decimal(str(row['sales_30d'] or 0))
        )
        total_affected += cursor.rowcount

    return total_affected


def generate_advertising_daily(report_date, shop_id=None):
    """
    生成单日广告效果报表

    简介: 从 amazon_ads_raw_reports 拉取单日数据，生成 4 个维度的广告报表。
    """
    report_type = 'advertising_daily'
    period = report_date

    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            if shop_id is not None:
                cursor.execute("SELECT id FROM amazon_shops WHERE id = %s AND status = 1", (shop_id,))
            else:
                cursor.execute("SELECT id FROM amazon_shops WHERE status = 1")
            shops = [r['id'] for r in cursor.fetchall()]

        total_affected = 0
        for sid in shops:
            log_id = _log_generation_start(report_type, period, sid)
            try:
                with conn.cursor() as cursor:
                    affected = _generate_advertising_from_raw(
                        cursor, sid, 'daily', report_date, '', '', report_date, report_date
                    )
                    total_affected += affected
                conn.commit()
                if log_id:
                    _log_generation_end(log_id, 'success', affected)
            except Exception as e:
                conn.rollback()
                if log_id:
                    _log_generation_end(log_id, 'failed', 0, str(e)[:500])
                raise

        return {"status": "success", "affected_rows": total_affected, "shops_processed": len(shops)}
    finally:
        conn.close()


def generate_yesterday_reports():
    """
    一键生成全部定时报表（Cron 入口）

    简介: 生成最近10天日报 + SKU利润 + SKU销售汇总 + 库存周转 + 广告日报。

    详细:
      - 日报: 生成最近10天的经营日报 + 广告日报
      - SKU 利润: 与经营日报同步更新
      - SKU 销售汇总: 以最新日报为止日
      - 库存周转: 生成当前库存周转数据
      - 时区: 经营日期使用美国站太平洋时间，与 Amazon 数据时间一致
    """
    pdt_today = calendar.closed_day()+calendar.DAY
    results = {}

    for i in range(1, 11):
        report_date = (pdt_today - timedelta(days=i)).strftime('%Y-%m-%d')
        print(f"[Report] generate daily: {report_date}")
        results[f'business_daily_{report_date}'] = generate_business_daily(report_date)

    yesterday = (pdt_today - timedelta(days=1)).strftime('%Y-%m-%d')
    latest = results[f'business_daily_{yesterday}']
    results['sku_profit'] = dict(latest, affected_rows=latest['sku_rows'])
    results['sku_sales'] = generate_sku_sales(yesterday)
    results['inventory_turnover'] = generate_inventory_turnover()

    for i in range(1, 11):
        report_date = (pdt_today - timedelta(days=i)).strftime('%Y-%m-%d')
        results[f'advertising_daily_{report_date}'] = generate_advertising_daily(report_date)

    return results
