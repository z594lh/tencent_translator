"""销售及库存快照生成。"""
from datetime import timedelta
from decimal import Decimal
from core.database import get_db_connection
from services.costing.profit import get_exchange_rate
from services import selling_prices
from services.business_reports import calendar
from services.selling_prices import repository as price_repository
from services.business_reports.repository import _log_generation_start, _log_generation_end, _shop_products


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
                    cursor.execute("SELECT seller_sku, asin, fulfillable_quantity FROM v_inventory_current WHERE shop_id = %s", (sid,))
                    inventory_map = {(r['seller_sku'],r['asin']): int(r['fulfillable_quantity'] or 0) for r in cursor.fetchall()}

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
                            sid, sku, asin, pname, str(data_end), inventory_map.get((sku,asin), 0),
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
