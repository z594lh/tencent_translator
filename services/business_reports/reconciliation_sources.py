"""经营对账只读来源。项目合计、逐日核对和明细使用相同的交易判定与分类。"""
from services.amazon_finance import queries as q
from services.amazon_finance.ledger import FEES, NAMES

# 直接用账本拆分后的分类。冲正和更正与原扣款同类，沿用平台原符号。
FEE_LABELS = {
    'storage': FEES['FBAStorageBilling'], 'aged': FEES['FBALongTermStorageBilling'],
    'subscription': FEES['Subscription'], 'disposal': FEES['FBADisposal'],
    'removal': FEES['FBARemoval'], 'inbound': FEES['FBAInboundConvenience'],
    'liquidation': NAMES['RecommerceLiquidation'],
}
LABELS = {
    'shipment':'发货净额', 'estimate':'暂估销售及费用', 'refund':'退款净额',
    'fba_credit':'FBA 配送费优惠', 'ads':'广告费', **FEE_LABELS,
    'reimbursement':'库存赔偿及追回', 'other':'其他平台交易', 'unclassified':'待分类费用',
}
# CASE 保证一行仅计一次。发货和退款保持交易净额，避免把其中的佣金或税再次计入服务费。
ENTRY_KEY = """CASE
 WHEN t.kind='Shipment' AND l.item_path='Expenses / AmazonFees / FBAPerUnitFulfillmentFee / Promo'
   THEN 'fba_credit'
 WHEN t.kind='Shipment' THEN 'shipment'
 WHEN t.kind='Refund' THEN 'refund'
 WHEN t.kind='ProductAdsPayment' THEN 'ads'
 WHEN t.kind='FBAInventoryReimbursement' THEN 'reimbursement'
 WHEN t.kind LIKE 'ServiceFee%%' OR t.kind='RemovalShipment' THEN
   CASE l.category """ + ' '.join(f"WHEN %s THEN '{key}'" for key in FEE_LABELS) + """
   WHEN '零金额' THEN 'other' ELSE 'unclassified' END
 WHEN l.category IN ('待分类','拆分待核对') THEN 'unclassified'
 ELSE 'other' END"""
ENTRY_PARAMS = tuple(FEE_LABELS.values())
# 与财务总览一样先判断交易，后连接拆分行。划拨和后续释放副本不进入净收入。
ENTRIES = f""" FROM
    (SELECT e.scope_id,e.transaction_id,e.posted_at,e.kind,e.order_id,e.status,
     {q.TRANSACTION_EVENT} event_bucket FROM amazon_finance_events e {q.PERIOD_FILTER}
     LIMIT 18446744073709551615) t JOIN amazon_finance_entries l
    ON l.scope_id=t.scope_id AND l.transaction_id=t.transaction_id"""
BUCKET = f"IF(t.event_bucket='adhoc',{q.MICRO_DEPOSIT},t.event_bucket)"
SOURCE_AMOUNT = 'COALESCE(sales,0)-fba-commission-refund'
# 未生成日报的日期不能单独拿遗留来源参与核对。
HAS_REPORT = """EXISTS (SELECT 1 FROM report_business b WHERE b.shop_id=%s
    AND b.report_type='daily' AND b.report_date=s.report_date)"""


def trace(cur, p, args, first, last):
    """按日期或项目查一侧。只多取一条判断下一页，不反复统计全部交易。"""
    side, key = args.get('side','finance'), args.get('key','')
    if side not in ('business','finance','unknown') or (key and key not in LABELS):
        raise q.Invalid('无效的对账来源或项目')
    if side == 'unknown' and key:
        raise q.Invalid('待核对流水不计入已入账项目')
    size, offset = q.paging(args)
    a = p.account
    if side == 'business':
        if key == 'ads':
            query = """SELECT report_date day,'spCampaigns' kind,-ad_cost amount FROM report_business
                WHERE shop_id=%s AND report_type='daily' AND report_date BETWEEN %s AND %s
                ORDER BY report_date DESC"""
            params = (a.id,first,last)
        else:
            kinds = ('estimate','estimate_fee') if key=='estimate' else (key,)
            query = f"""SELECT report_date day,source_kind kind,source_id reference,order_id,sku,
                {SOURCE_AMOUNT} amount,line_no FROM report_business_sources s
                WHERE scope_id=%s AND report_date BETWEEN %s AND %s AND {HAS_REPORT}"""
            params = (a.scope,first,last,a.id)
            if key:
                query += ' AND source_kind IN %s'
                params += (kinds,)
            else:
                query += """ UNION ALL SELECT report_date,'spCampaigns',NULL,NULL,NULL,-ad_cost,0
                    FROM report_business WHERE shop_id=%s AND report_type='daily' AND report_date BETWEEN %s AND %s"""
                params += (a.id,first,last)
            query += ' ORDER BY day DESC,line_no,kind'
    else:
        query = f"""SELECT t.posted_at,t.kind,t.status,t.transaction_id reference,t.order_id,
            l.category,l.item_path,l.line_no,l.amount,{ENTRY_KEY} entry_key
            {ENTRIES} WHERE {BUCKET}=%s"""
        params = ENTRY_PARAMS + p.params + ('unknown' if side=='unknown' else 'booked',)
        if key:
            query += f' AND {ENTRY_KEY}=%s'
            params += ENTRY_PARAMS + (key,)
        query += ' ORDER BY t.posted_at DESC,t.transaction_id,l.line_no'
    cur.execute(query+' LIMIT %s OFFSET %s',params+(size+1,offset))
    rows = cur.fetchall()
    items = rows[:size]
    for row in items:
        if side=='business':
            kind = row['kind']
            row['entry_key'] = {'spCampaigns':'ads','estimate_fee':'estimate'}.get(kind,kind)
        else:
            row['posted_at'] = a.local(row['posted_at'])
            row['day'] = row['posted_at'].date()
        row['label'] = LABELS.get(row['entry_key'],'待核对')
    return dict(items=items,more=len(rows)>size)
