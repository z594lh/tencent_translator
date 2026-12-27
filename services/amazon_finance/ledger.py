"""交易原文和拆分明细在同一事务写入。只使用交易级 breakdown，不能再叠加 items。"""
import json
import re
from decimal import Decimal

from .accounts import utc

CASH = {'Transfer','DebtRecovery','AdhocDisbursement'}
INCOME_TYPES = {'Shipment','Refund','ProductAdsPayment','RemovalShipment','Retrocharge',
                'ServiceFee','ServiceFee - Correction','ServiceFee - Reversal','FBAInventoryReimbursement'}
FEES = {
    'FBADisposal':'库存弃置费','FBAStorageBilling':'月度仓储费',
    'FBALongTermStorageBilling':'超龄仓储费','Subscription':'店铺月租',
    'FBAInboundConvenience':'入库服务费','FBARemoval':'库存移除费',
}
NAMES = {
    'ProductCharges':'商品销售','Shipping':'运费','PromoRebates':'促销优惠',
    'Commission':'销售佣金','FBAPerUnitFulfillmentFee':'FBA 配送费',
    'ShippingChargeback':'运费扣回','GiftwrapChargeback':'礼品包装扣回',
    'AdvertisingFee':'广告扣款','FBAInventoryReimbursement':'库存赔偿',
    'FBAReversedReimbursement':'赔偿追回','RecommerceLiquidation':'清算收入',
    'GiftWrap':'礼品包装','Tax':'税费','AmazonFees':'亚马逊费用',
    'StorageBillingFee':'月度仓储费','SubscriptionFee':'店铺月租',
    'LongTermStorageFee':'超龄仓储费','FBADisposalFee':'库存弃置费',
}


def money(value):
    n = Decimal(str(value))
    if not n.is_finite() or n != n.quantize(Decimal('0.000001')):
        raise ValueError('金额精度异常')
    return n


def category(kind, description, parts):
    if kind in CASH:
        return {'Transfer':'资金划拨','DebtRecovery':'外部补缴','AdhocDisbursement':'其他划拨'}[kind]
    if kind == 'Retrocharge':
        return '税费追溯调整'
    if kind.startswith('ServiceFee') and description in FEES:
        return FEES[description]
    if kind == 'Refund':
        return '销售退款' if parts[0] == 'Refunded Sales' else '退款费用调整'
    for part in reversed(parts):
        if part in NAMES:
            return NAMES[part]
    return '待分类'


def split(tx, currency, total):
    def expand(nodes, path):
        result = []
        for node in nodes:
            parts = path + [node['breakdownType']]
            obj = node['breakdownAmount']
            if obj['currencyCode'] != currency:
                raise ValueError('交易币种不统一')
            amount = money(obj['currencyAmount'])
            children = expand(node.get('breakdowns') or [], parts)
            if children and sum(x[2] for x in children) == amount:
                result.extend(children)
            elif amount or children:
                label = category(tx['transactionType'],tx.get('description'),parts)
                result.append(('拆分待核对' if children else label, ' / '.join(parts), amount))
        return result
    lines = expand(tx.get('breakdowns') or [], [])
    if not lines or sum(x[2] for x in lines) != total:
        label = '拆分待核对' if total or lines else '零金额'
        return [(label, tx.get('description') or tx['transactionType'], total)]
    return lines


def prepare(account, tx, origin):
    metadata = tx.get('sellingPartnerMetadata') or {}
    markets = {v for v in (metadata.get('marketplaceId'), (tx.get('marketplaceDetails') or {}).get('marketplaceId')) if v}
    if markets != {account.market} or metadata.get('sellingPartnerId') != account.seller:
        return None
    tid = tx['transactionId']
    posted = utc(tx['postedDate'])
    obj = tx['totalAmount']
    currency, amount = obj['currencyCode'], money(obj['currencyAmount'])
    if not tid or not posted or not re.fullmatch('[A-Z]{3}', currency):
        raise ValueError('交易信息不完整')
    refs = {r['relatedIdentifierName']:r.get('relatedIdentifierValue') for r in tx.get('relatedIdentifiers') or []}
    products = sorted({ctx[key] for item in tx.get('items') or [] for ctx in item.get('contexts') or []
                       for key in ('sku','asin') if ctx.get(key)})
    event = (account.scope,account.id,tid,posted,currency,amount,tx['transactionType'],tx['transactionStatus'],
             refs.get('FINANCIAL_EVENT_GROUP_ID'),refs.get('SETTLEMENT_ID'),refs.get('ORDER_ID'),
             refs.get('DEFERRED_TRANSACTION_ID'),refs.get('RELEASE_TRANSACTION_ID'),
             ' · '.join(products),json.dumps(tx,ensure_ascii=False,separators=(',',':')),origin)
    entries = [(account.scope,tid,i,*line) for i,line in enumerate(split(tx,currency,amount),1)]
    return event,entries


COLUMNS = ('scope_id,shop_id,transaction_id,posted_at,currency,amount,kind,status,group_id,'
           'settlement_id,order_id,deferred_id,release_id,products,raw_json,origin').split(',')
UPSERT = ('INSERT INTO amazon_finance_events (' + ','.join(COLUMNS) + ') VALUES (' +
          ','.join(['%s']*len(COLUMNS)) + ') ON DUPLICATE KEY UPDATE ' +
          ','.join(f'{k}=VALUES({k})' for k in COLUMNS[3:]))


def store(cur, account, transactions, origin):
    records = {}
    skipped = 0
    for tx in transactions:
        row = prepare(account,tx,origin)
        if row is None:
            skipped += 1
            continue
        key = row[0][2]
        if key in records and records[key][0][:14] != row[0][:14]:
            raise ValueError('同一交易编号的金额或归属存在冲突')
        records[key] = row
    if records:
        cur.executemany(UPSERT,[x[0] for x in records.values()])
        cur.execute('DELETE FROM amazon_finance_entries WHERE scope_id=%s AND transaction_id IN %s',
                    (account.scope,tuple(records)))
        cur.executemany('''INSERT INTO amazon_finance_entries
            (scope_id,transaction_id,line_no,category,item_path,amount) VALUES (%s,%s,%s,%s,%s,%s)''',
            [line for _,lines in records.values() for line in lines])
    return len(records),skipped


def import_history(cur, account):
    # 旧表仅作首次历史种子，已从新接口同步的记录不被旧快照覆盖。
    last = total = skipped = 0
    while True:
        cur.execute("""SELECT f.id,f.raw_json FROM amazon_order_finances f
            WHERE f.shop_id=%s AND f.id>%s AND NOT EXISTS (
            SELECT 1 FROM amazon_finance_events e WHERE e.scope_id=%s
            AND e.transaction_id=f.transaction_id COLLATE utf8mb4_bin)
            ORDER BY f.id LIMIT 250""",(account.id,last,account.scope))
        rows = cur.fetchall()
        if not rows:
            return total,skipped
        last = rows[-1]['id']
        saved,ignored = store(cur,account,[json.loads(r['raw_json']) for r in rows],'history')
        total += saved
        skipped += ignored
