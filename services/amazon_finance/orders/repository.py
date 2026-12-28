"""按原订单购买日读取当店账本。报表数据和订单页面均不访问平台。"""
import json
from collections import defaultdict
from decimal import Decimal
from uuid import uuid4

from ..accounts import active_account
from .fees import extract_fees_from_items


def by_orders(cur,a,orders):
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
    return shipments,dict(refunds)


def schedule(cur,a,orders):
    """只重建已存在的购买日报，避免新订单提前触发当日报表。"""
    if not orders or a.market!='ATVPDKIKX0DER':
        return
    cur.execute("""SELECT DISTINCT DATE(o.purchase_date) day FROM amazon_orders o
        JOIN report_business b ON b.shop_id=o.shop_id AND b.report_type='daily'
         AND b.report_date=DATE(o.purchase_date)
        WHERE o.shop_id=%s AND o.marketplace_id=%s AND o.amazon_order_id IN %s""",
        (a.id,a.market,tuple(orders)))
    dates = cur.fetchall()
    if dates:
        cur.executemany("""INSERT INTO amazon_finance_report_queue
            (scope_id,shop_id,report_date,change_id,requested_at) VALUES (%s,%s,%s,%s,UTC_TIMESTAMP())
            ON DUPLICATE KEY UPDATE change_id=VALUES(change_id),requested_at=VALUES(requested_at),attempts=0""",
            [(a.scope,a.id,r['day'],uuid4().hex) for r in dates])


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
