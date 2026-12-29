"""单店业务日 SKU 利润明细，复用同一批成交价。"""
from decimal import Decimal
from services import selling_prices
from services.business_reports.repository import _shop_products


def _write_sku_profit(cursor, sid, report_date, costs_for, priced):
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
        unit_costs = costs_for(sku)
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
