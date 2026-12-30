"""只映射已核对的订单字段。金额均为整行金额，不再乘件数或重复减优惠。"""
import json
import re
from datetime import timezone
from decimal import Decimal

from services.amazon_finance.accounts import utc
from services.business_reports.calendar import ORDER_STORAGE

STATES = dict(PENDING_AVAILABILITY='PendingAvailability', PENDING='Pending', UNSHIPPED='Unshipped',
              PARTIALLY_SHIPPED='PartiallyShipped', SHIPPED='Shipped', CANCELLED='Canceled',
              UNFULFILLABLE='Unfulfillable')
CHANNELS = {'AMAZON':'AFN','MERCHANT':'MFN'}
CHARGES = {'ITEM':'item_price','SHIPPING':'shipping_price','GIFT_WRAP':'gift_wrap_price','COD_FEE':'cod_fee'}
DETAILS = {'TAX':{'ITEM':'item_tax','SHIPPING':'shipping_tax','GIFT_WRAP':'gift_wrap_tax'},
           'DISCOUNT':{'ITEM':'promotion_discount','SHIPPING':'shipping_discount','COD_FEE':'cod_fee_discount'}}
FIELDS = list(CHARGES.values()) + [key for group in DETAILS.values() for key in group.values()]


def identifier(value):
    if not isinstance(value,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,50}',value):
        raise ValueError('订单标识异常')
    return value


def stored(value):
    return utc(value).replace(tzinfo=timezone.utc).astimezone(ORDER_STORAGE).replace(tzinfo=None) if value else None


def amount(block, currency):
    n = Decimal(str(block['amount']))
    if (not n.is_finite() or n != n.quantize(Decimal('0.01')) or abs(n)>=10**10
            or block['currencyCode'] != currency):
        raise ValueError('订单币种或精度异常')
    return n


def _money(row, proceeds, currency):
    values = {}
    net = Decimal(0)
    for part in proceeds.get('breakdowns',[]):
        kind = part['type']
        subtotal = amount(part['subtotal'],currency)
        net += -subtotal if kind=='DISCOUNT' else subtotal
        if kind in CHARGES:
            name = CHARGES[kind]
            values[name] = values.get(name,0)+subtotal
        elif kind in DETAILS:
            check = Decimal(0)
            for sub in part.get('detailedBreakdowns',[]):
                n = amount(sub['value'],currency)
                check += n
                name = DETAILS[kind].get(sub['subtype'])
                if name:
                    values[name] = values.get(name,0)+n
                elif kind=='DISCOUNT' and n:
                    raise ValueError('折扣无法归属')
            if kind=='DISCOUNT' and check!=subtotal:
                raise ValueError('优惠拆分不完整')
        elif subtotal:
            raise ValueError('未知订单费用')
    if proceeds.get('proceedsTotal') and net!=amount(proceeds['proceedsTotal'],currency):
        raise ValueError('商品金额拆分不完整')
    if 'item_price' in values:
        values.setdefault('promotion_discount',Decimal(0))
        values.setdefault('shipping_discount',Decimal(0))
        if not 0<=values['promotion_discount']<=values['item_price']:
            raise ValueError('商品折扣超出范围')
    for key in FIELDS:
        row[key+'_amount'] = values.get(key)
        row[key+'_currency_code'] = currency if key in values else None


def _quantity(n):
    if type(n) is not int or n<0:
        raise ValueError('订单数量异常')
    return n


def _line(base, item, currency, state, replacement):
    product, fulfillment = item['product'], item.get('fulfillment') or {}
    qty = _quantity(item['quantityOrdered'])
    shipped = _quantity(fulfillment.get('quantityFulfilled',qty if state=='Shipped' else 0))
    if (not qty and state!='Canceled' and not item.get('cancellation',{}).get('cancellationExecution')) or shipped>qty or not product.get('sellerSku') or not product.get('asin'):
        raise ValueError('商品信息缺失')
    if state=='PartiallyShipped' and 'quantityFulfilled' not in fulfillment:
        raise ValueError('部分配送数量未知')
    if state=='Shipped' and shipped!=qty and not item.get('cancellation',{}).get('cancellationExecution'):
        raise ValueError('发货数量不完整')
    request = item.get('cancellation',{}).get('cancellationRequest') or {}
    promos = [p['promotionId'] for p in item.get('promotion',{}).get('breakdowns',[]) if p.get('promotionId')]
    condition = product.get('condition') or {}
    row = dict(base, order_item_id=identifier(item['orderItemId']),quantity_ordered=qty,
               quantity_shipped=shipped,asin=product['asin'],seller_sku=product['sellerSku'],
               title=product.get('title'),condition_id=condition.get('conditionType'),
               condition_subtype_id=condition.get('conditionSubtype'),
               promotion_ids=json.dumps(promos) if promos else None,
               is_transparency=int('TRANSPARENCY' in item.get('programs',[])),
               buyer_requested_cancel=int(request.get('requester')=='BUYER'),
               buyer_cancel_reason=request.get('cancelReason'))
    _money(row,item.get('proceeds') or {},currency)
    if state in ('Shipped','PartiallyShipped') and shipped and row['item_price_amount'] is None and not replacement:
        raise ValueError('已发货商品金额缺失')
    return row


def snapshot(a, raw):
    channel, fulfillment = raw['salesChannel'],raw['fulfillment']
    oid = identifier(raw['orderId'])
    if channel['marketplaceId']!=a.market:
        raise ValueError('响应站点不符')
    state = STATES[fulfillment['fulfillmentStatus']]
    programs = raw.get('programs',[])
    originals = [identifier(r['orderId']) for r in raw.get('associatedOrders',[])
                 if r.get('associationType')=='REPLACEMENT_ORIGINAL_ID']
    if len(originals)>1 or oid in originals:
        raise ValueError('换货原单不明确')
    base = dict(shop_id=a.id,marketplace_id=a.market,amazon_order_id=oid)
    total = raw.get('proceeds',{}).get('grandTotal')
    currency = total['currencyCode'] if total else a.currency
    if not re.fullmatch('[A-Z]{3}',currency):
        raise ValueError('订单币种异常')
    lines = [_line(base,i,currency,state,bool(originals)) for i in raw['orderItems']]
    if not lines or len({r['order_item_id'] for r in lines})!=len(lines):
        raise ValueError('订单明细为空或行号重复')
    shipped = sum(r['quantity_shipped'] for r in lines)
    pending = sum(_quantity(i.get('fulfillment',{}).get('quantityUnfulfilled',
                  0 if state=='Canceled' else row['quantity_ordered']-row['quantity_shipped']))
                  for i,row in zip(raw['orderItems'],lines))
    if state=='Shipped' and not total and not originals:
        raise ValueError('已发货订单总金额缺失')
    if state!='Canceled' and pending+shipped>sum(line['quantity_ordered'] for line in lines):
        raise ValueError('发货数量超过订购数')
    payments = [r.get('paymentMethod') for r in raw.get('payment',{}).get('paymentExecutions',[]) if r.get('paymentMethod')]
    window = fulfillment.get('shipByWindow') or {}
    header = dict(base,order_status=state,fulfillment_channel=CHANNELS[fulfillment['fulfilledBy']],
        purchase_date=stored(raw['createdTime']),last_update_date=stored(raw['lastUpdatedTime']),
        order_total_amount=amount(total,currency) if total else None,
        order_total_currency_code=currency if total else None,
        number_of_items_shipped=shipped,number_of_items_unshipped=pending,
        payment_method=payments[0] if payments else None,
        payment_method_details=json.dumps(payments) if payments else None,
        sales_channel=channel.get('marketplaceName'),
        seller_order_id=next((r['aliasId'] for r in raw.get('orderAliases',[]) if r['aliasType']=='SELLER_ORDER_ID'),None),
        shipment_service_level_category=fulfillment.get('fulfillmentServiceLevel'),
        earliest_ship_date=stored(window.get('earliestDateTime')),latest_ship_date=stored(window.get('latestDateTime')),
        latest_delivery_date=stored(fulfillment.get('deliverByWindow',{}).get('latestDateTime')),
        is_business_order=int('AMAZON_BUSINESS' in programs),is_prime=int('PRIME' in programs),
        is_iba=int('INVOICE_BY_AMAZON' in programs),is_replacement_order=int(bool(originals)),
        replaced_order_id=originals[0] if originals else None,is_premium_order=int('PREMIUM' in programs),
        is_ispu=int('IN_STORE_PICK_UP' in programs),timezone='UTC-07:00')
    if not header['purchase_date'] or not header['last_update_date']:
        raise ValueError('订单时间缺失')
    return header,lines
