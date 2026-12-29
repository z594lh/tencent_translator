"""按原订单购买日读取当店账本。报表数据和订单页面均不访问平台。"""
import json
from collections import defaultdict
from decimal import Decimal

from ..accounts import active_account
from .fees import extract_fees_from_items
from .items import COLUMNS, project


def _retry_promotion_prices(cur, account, shipments):
    """旧投影可能早于优惠规则更新。只读异常交易原文，不改账本或重算已确认行。"""
    pending = {tx['transaction_id']: tx for tx in shipments
               if any(i['price_issue'] == 'unknown_promotion_adjustment' for i in tx['items'])}
    if not pending:
        return
    cur.execute("""SELECT transaction_id,order_id,raw_json FROM amazon_finance_events
        WHERE scope_id=%s AND currency=%s AND kind='Shipment' AND transaction_id IN %s""",
        (account.scope, account.currency, tuple(pending)))
    for row in cur.fetchall():
        tx = pending[row['transaction_id']]
        raw = json.loads(row['raw_json'], parse_float=Decimal)
        if (row['order_id'] != tx['amazon_order_id'] or raw.get('transactionId') != row['transaction_id']
                or raw.get('transactionType') != 'Shipment'
                or (raw.get('totalAmount') or {}).get('currencyCode') != account.currency):
            continue
        diagnostics = {}
        projected = project(account.scope, raw, diagnostics=diagnostics)
        for item in tx['items']:
            index = item['item_no']
            if item['price_issue'] != 'unknown_promotion_adjustment' or not 0 <= index < len(projected):
                continue
            fresh = dict(zip(COLUMNS, projected[index]))
            # 同一商品可能分包或多行，必须核对原行身份、数量和费用，不能仅凭 SKU 替换。
            if all(item[k] == fresh[k] for k in item if k not in ('sales','price_issue')):
                if not fresh['price_issue']:
                    item.update(sales=fresh['sales'], price_issue=None)
                elif diagnostics.get(index):
                    item.update(diagnostics[index])


def by_orders(cur,a,orders,refund_sources=None):
    """只返回经营报表所需商品数据，同笔退款只取一次交易净额。"""
    if not orders:
        return [],{}
    cur.execute("""SELECT e.transaction_id,e.order_id,e.status,e.kind,e.amount,e.currency,
        e.deferred_id,e.release_id,i.item_no,i.shipment_id,i.order_item_id,i.sku,i.asin,i.quantity,
        i.item_amount,i.sales,i.price_issue,i.zero_replacement,i.fba,i.commission
        FROM amazon_finance_events e LEFT JOIN amazon_finance_order_items i USING(scope_id,transaction_id)
        WHERE e.scope_id=%s AND e.order_id IN %s AND e.kind IN ('Shipment','Refund')
        ORDER BY e.transaction_id,i.item_no""",(a.scope,tuple(orders)))
    groups = {}
    for row in cur.fetchall():
        if row['currency']!=a.currency:
            raise ValueError('订单财务币种与店铺报表不一致')
        tx = groups.setdefault(row['transaction_id'],dict(transaction_id=row['transaction_id'],
            amazon_order_id=row['order_id'],transaction_status=row['status'],kind=row['kind'],
            amount=row['amount'],deferred=row['deferred_id'],release=row['release_id'],items=[]))
        if row['item_no'] is not None:
            tx['items'].append({k:row[k] for k in ('item_no','shipment_id','order_item_id','sku','asin',
                'quantity','item_amount','sales','price_issue','zero_replacement','fba','commission')})
    shipments,refunds = [],defaultdict(Decimal)
    seen = set()
    for tx in groups.values():
        if tx['kind']=='Shipment':
            shipments.append(tx)
        elif tx['transaction_status']=='RELEASED':
            identity = (tx['amazon_order_id'],tx['deferred'] or tx['transaction_id'])
            if identity in seen:
                raise ValueError('同一暂缓退款有多笔放款，请核对原始流水')
            seen.add(identity)
            if refund_sources is not None:
                refund_sources.append((tx['amazon_order_id'],tx['transaction_id'],-tx['amount']))
            # 优先使用可完整守恒的商品净额。仅一款商品时整笔归属该商品。
            items = tx['items']
            skus = orders[tx['amazon_order_id']]
            if len(skus)==1:
                refunds[next(iter(skus))] -= tx['amount']
            elif (items and all(r['sku'] in skus and r['item_amount'] is not None for r in items)
                  and sum(r['item_amount'] for r in items)==tx['amount']):
                for r in items:
                    refunds[r['sku']] -= r['item_amount']
            else:
                # 未分摊金额只计入店铺，不能把退款摊给当天其他商品。
                refunds[None] -= tx['amount']
    _retry_promotion_prices(cur, a, shipments)
    return shipments,dict(refunds)


def list_transactions(cur,shop_id,amazon_order_id=None,transaction_type=None,page=None,page_size=20):
    a = active_account(cur,shop_id)
    where = ' FROM amazon_finance_events WHERE scope_id=%s'
    args = [a.scope]
    if amazon_order_id:
        where += ' AND order_id=%s'
        args.append(amazon_order_id)
    if transaction_type:
        where += ' AND kind=%s'
        args.append(transaction_type)
    order = ' ORDER BY posted_at DESC,transaction_id'
    if page:
        cur.execute('SELECT COUNT(*) total'+where,args)
        total = cur.fetchone()['total']
        order += ' LIMIT %s OFFSET %s'
        args.extend((page_size,(page-1)*page_size))
    cur.execute("""SELECT shop_id,transaction_id,order_id AS amazon_order_id,kind transaction_type,
        status transaction_status,posted_at posted_date,amount total_amount,currency total_currency_code,
        raw_json"""+where+order,args)
    rows = list(cur.fetchall())
    for row in rows:
        raw = json.loads(row['raw_json'])
        items = raw.get('items') or []
        charges,fba,commission = extract_fees_from_items(items)
        row.update(raw_json=raw,items_json=items,breakdowns_json=raw.get('breakdowns') or [],
                   marketplace_id=a.market,description=raw.get('description'),posted_date=str(row['posted_date']),
                   product_charges=charges,fba_fees=fba,commission=commission)
    return dict(list=rows,total=total,page=page,page_size=page_size) if page else rows
