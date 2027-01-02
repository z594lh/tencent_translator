"""Listing 可见行的保本价试算。只用本地已识别成本，不以通用估算值填补缺失。"""
from decimal import Decimal, ROUND_CEILING

from services.amazon_finance.accounts import accounts
from services.amazon_finance.orders.fees import scoped_fee
from services.costing.profit import allocate_headway, calculate_suggested_price, get_exchange_rate
from services.inbound.shipping import latest_waybills


def _ladder(cur, listing, product, bill, account, rate):
    if not product or not product['purchase_cost'] or product['purchase_cost'] <= 0:
        return {'note': '缺少有效采购成本'}
    if not product['weight_kg'] or product['weight_kg'] <= 0:
        return {'note': '缺少单件重量'}
    if not rate or rate <= 0:
        return {'note': '缺少人民币兑美元汇率'}
    if not account or listing['marketplace_id'] != account.market or account.currency != 'USD':
        return {'note': '当前站点缺少可核实的美元成本口径'}
    if listing.get('currency') not in (None, account.currency):
        return {'note': '报价与成本币种不一致'}
    fee = scoped_fee(product, account)
    if not fee:
        return {'note': '缺少同店同币种的费用记录'}
    fba = fee['real_fba_fee'] or fee['fba_fee']
    commission = fee['real_commission_rate'] or fee['commission_rate']
    if not fba or fba <= 0 or not commission or not 0 < commission < 1:
        return {'note': '配送费或佣金费率缺失或异常'}
    freight, _, evidence = allocate_headway(cur, bill, listing['sku'], product)
    if evidence.get('note') or freight < 0:
        return {'note': evidence.get('note') or '头程费用异常'}
    fixed = (product['purchase_cost'] + freight) * rate + fba
    targets = []
    for margin in (0, 10, 20, 30, 40, 50):
        amount = calculate_suggested_price(fixed, commission, Decimal(0), Decimal(0),
                                           Decimal(margin) / 100, price_rounding=ROUND_CEILING)
        targets.append({'margin': margin, 'price': amount['suggested_price']})
    return {'currency': account.currency, 'targets': targets, 'commission_pct': commission * 100,
            'purchase_cny': product['purchase_cost'], 'headway_cny': freight, 'exchange_rate': rate,
            'fba_fee': fba, 'fba_from_order': bool(fee['real_fba_fee']),
            'fixed': fixed.quantize(Decimal('0.0001'))}


def attach_cost_prices(cur, rows):
    groups = {}
    for row in rows:
        if row['kind'] != 'parent':
            groups.setdefault(row['shop_id'], []).append(row)
    if not groups:
        return
    account_map = {sid: account for sid, _, account in accounts(cur) if sid in groups}
    rate = get_exchange_rate(cur, fallback=None)
    for sid, items in groups.items():
        for i in range(0, len(items), 60):
            batch = items[i:i+60]
            marks = ','.join(['%s'] * len(batch))
            cur.execute(f"""SELECT l.id,p.purchase_cost,p.weight_kg,f.currency,f.real_scope_id,
                       f.real_fba_fee,f.real_commission_rate,f.fba_fee,f.commission_rate
                FROM amazon_listings l JOIN product_sales p
                  ON p.shop_id=l.shop_id AND p.listing_id=l.id AND p.seller_sku=l.sku COLLATE utf8mb4_bin
                 AND p.status=1 AND BINARY p.asin=BINARY l.asin
                LEFT JOIN amazon_product_fees f ON f.shop_id=l.shop_id AND BINARY f.sku=BINARY l.sku
                 AND (NULLIF(f.asin,'') IS NULL OR BINARY f.asin=BINARY l.asin)
                WHERE l.shop_id=%s AND l.id IN ({marks})""", [sid, *(r['id'] for r in batch)])
            products = {r['id']: r for r in cur.fetchall()}
            bills = latest_waybills(cur, sid, [r['sku'] for r in batch if r['id'] in products])
            for row in batch:
                row['cost_price'] = _ladder(cur, row, products.get(row['id']), bills.get(row['sku']),
                                            account_map.get(sid), rate)
