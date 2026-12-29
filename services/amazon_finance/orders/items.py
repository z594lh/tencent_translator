"""从账本原文生成订单商品行，不按 SKU 拆分店铺级费用。"""
from decimal import Decimal
from core.money import number
from .fees import extract_fees_from_items

COLUMNS = ('scope_id','transaction_id','item_no','shipment_id','order_item_id','sku','asin','quantity',
           'item_amount','sales','price_issue','zero_replacement','fba','commission','charges')


def financial_amount(item, currency, *, diagnostic=None):
    """仅取商品本金净额和独立商品优惠，不扣FBA/佣金、运费或税。"""
    amount=None;extra=Decimal(0)
    for part in item.get('breakdowns',[]) or []:
        kind=part.get('breakdownType');value=part.get('breakdownAmount') or {}
        if kind not in ('ProductCharges','PromoRebates'):continue
        if value.get('currencyCode')!=currency:return None,'financial_currency_mismatch'
        if kind=='ProductCharges':
            if amount is not None:return None,'multiple_product_charge_groups'
            # ProductCharges也可能有Shipping/GiftWrap等子项，仅商品本金用于本入口。
            principal = [x for x in part.get('breakdowns',[]) if x.get('breakdownType') in ('OurPricePrincipal','Principal')]
            if len(principal) != 1:return None,'financial_principal_unconfirmed'
            principal_value = principal[0].get('breakdownAmount') or {}
            if principal_value.get('currencyCode') != currency:return None,'financial_currency_mismatch'
            amount=number(principal_value.get('currencyAmount'))
        else:
            children=part.get('breakdowns') or []
            if not children and number(value.get('currencyAmount'))!=0:return None,'unknown_promotion_adjustment'
            for child in children:
                name=child.get('breakdownType');v=child.get('breakdownAmount') or {}
                if name in ('ShippingDiscount','ShippingDiscountTax','PromotionDiscountTax'):continue
                # OurPriceDiscount 是带符号的商品优惠，只计子项，不再叠加父金额或订单优惠。
                if name not in ('OurPriceDiscount','PrincipalDiscount','PromotionDiscount','ItemPromotionDiscount','ItemDiscount'):
                    if diagnostic is not None and isinstance(name,str) and name.isascii() and name.isidentifier():
                        diagnostic['adjustment'] = name[:64]
                    return None,'unknown_promotion_adjustment'
                value=number(v.get('currencyAmount'))
                if v.get('currencyCode')!=currency or value is None:return None,'financial_discount_invalid'
                extra+=value
    if amount is None or amount+extra<0:return None,'financial_product_amount_missing'
    return amount+extra,None


def project(scope,tx, *, diagnostics=None):
    kind = tx['transactionType']
    if kind not in ('Shipment','Refund'):
        return []
    refs = {r['relatedIdentifierName']:r.get('relatedIdentifierValue') for r in tx.get('relatedIdentifiers') or []}
    shipment = refs.get('SHIPMENT_ID') or refs.get('OBFUSCATED_SHIPMENT_ID')
    currency = tx['totalAmount']['currencyCode']
    rows = []
    for index,item in enumerate(tx.get('items') or []):
        contexts = [x for x in item.get('contexts') or [] if x.get('contextType')=='ProductContext']
        ctx = contexts[0] if len(contexts)==1 else {}
        ids = {x.get('itemRelatedIdentifierName'):x.get('itemRelatedIdentifierValue')
               for x in item.get('relatedIdentifiers') or []}
        total = item.get('totalAmount') or {}
        qty = ctx.get('quantityShipped')
        qty = qty if type(qty) is int and qty>0 else None
        amount = total.get('currencyAmount')
        amount = None if amount is None else Decimal(str(amount))
        # 不允许商品币种与原交易混用，未知归属保留空字段。
        nodes = [item]
        while nodes:
            node = nodes.pop()
            obj = node.get('breakdownAmount') or node.get('totalAmount') or {}
            if obj.get('currencyCode') not in (None,currency):
                raise ValueError('订单商品币种与交易不一致')
            nodes.extend(node.get('breakdowns') or [])
        detail = diagnostics.setdefault(index,{}) if diagnostics is not None else None
        sales,issue = financial_amount(item,currency,diagnostic=detail) if kind=='Shipment' else (None,None)
        zero = not item.get('breakdowns') and amount==0
        charges,fba,commission = extract_fees_from_items([item]) if kind=='Shipment' else (None,None,None)
        rows.append((scope,tx['transactionId'],index,shipment,ids.get('ORDER_ITEM_ID'),ctx.get('sku'),
                     ctx.get('asin'),qty,amount,sales,issue,int(zero),fba,commission,charges))
    return rows


def replace_items(cur,a,transactions):
    keys = tuple(tx['transactionId'] for tx in transactions)
    if not keys:
        return set()
    where = ' WHERE scope_id=%s AND transaction_id IN %s'
    cur.execute('SELECT DISTINCT sku FROM amazon_finance_order_items'+where,(a.scope,keys))
    skus = {row['sku'] for row in cur.fetchall() if row['sku']}
    cur.execute('DELETE FROM amazon_finance_order_items'+where,(a.scope,keys))
    rows = [row for tx in transactions for row in project(a.scope,tx)]
    if rows:
        cur.executemany('INSERT INTO amazon_finance_order_items ('+','.join(COLUMNS)+') VALUES ('+
                        ','.join(['%s']*len(COLUMNS))+')',rows)
        skus.update(row[5] for row in rows if row[5])
    return skus
