"""订单列表和详情只读，先按订单分页，再将明细按店铺、订单号组装。"""
from collections import Counter, defaultdict
from datetime import timezone

from core.database import transaction
from core.validation import DomainError
from services.amazon_finance.accounts import accounts
from services.amazon_finance.queries import TRANSACTION_BUCKET, TRANSACTION_EVENT
from services.business_reports.calendar import bounds, ORDER_STORAGE, BJ, as_day
from services.business_reports.portfolio import order_sources
from .mapper import STATES

JOIN_PRODUCT = """ LEFT JOIN product_sales p ON p.shop_id=i.shop_id
 AND p.seller_sku=i.seller_sku COLLATE utf8mb4_bin AND BINARY p.seller_sku=BINARY i.seller_sku AND BINARY p.asin=BINARY i.asin """
COLUMNS = """o.shop_id,o.marketplace_id,o.amazon_order_id,o.order_status,o.purchase_date,
 o.last_update_date,o.order_total_amount,o.order_total_currency_code,o.fulfillment_channel,
 o.number_of_items_shipped,o.number_of_items_unshipped,o.is_business_order,o.is_replacement_order,
 o.replaced_order_id,o.sync_time,o.items_sync_time"""
EXTRA = """,o.seller_order_id,o.sales_channel,o.shipment_service_level_category,
 o.earliest_ship_date,o.latest_ship_date,o.latest_delivery_date,o.payment_method,
 o.is_prime,o.shipping_country_code,o.shipping_city,o.shipping_state_or_region,o.buyer_name,
 o.buyer_email,o.shipping_name,o.shipping_address_line1,o.shipping_postal_code"""
ITEMS = """i.shop_id,i.amazon_order_id,i.order_item_id,i.seller_sku,i.asin,i.title,
 i.quantity_ordered,i.quantity_shipped,i.item_price_amount,i.item_price_currency_code,
 i.promotion_discount_amount,i.shipping_discount_amount,i.shipping_price_amount,i.item_tax_amount,
 i.shipping_tax_amount,i.gift_wrap_price_amount,i.promotion_ids,i.buyer_requested_cancel,
 p.product_name local_product_name,p.declare_name_cn,p.declare_name_en,
 COALESCE(NULLIF(p.declare_name_cn,''),p.product_name) name_cn,
 COALESCE(NULLIF(l.main_image_url,''),p.image_url) local_image_url"""


def _stamp(dt,zone):
    return dt.replace(tzinfo=ORDER_STORAGE).astimezone(zone).isoformat(timespec='seconds') if dt else None


def _choices(cur):
    available = {sid:a for sid,_,a in accounts(cur) if a}
    cur.execute('SELECT shop_id,scope_id FROM amazon_order_sync_checkpoints')
    bound = {r['shop_id']:r['scope_id'] for r in cur.fetchall()}
    return {sid:a for sid,a in available.items() if bound.get(sid,a.scope)==a.scope}


def _options(stores):
    return [dict(id=a.id,name=a.name,market=a.market,zone=a.zone.key) for a in stores.values()]


def _scope(stores, args):
    value = args.get('shop_id','')
    if not value:
        raise ValueError('缺少店铺范围')
    ids = set(stores) if value=='all' else {int(s) for s in value.split(',')}
    if not ids.issubset(stores):
        raise ValueError('店铺不可用或绑定需要复核')
    sites = set(filter(None,args.get('markets','').split(',')))
    first,last = (args.get(k) for k in ('purchase_date_from','purchase_date_to'))
    if first and last and as_day(first)>as_day(last):
        raise ValueError('无效日期范围')
    selected = [stores[sid] for sid in sorted(ids) if not sites or stores[sid].market in sites]
    source = 'amazon_orders o'
    clauses,params = [],[]
    if 'business_report' in args:
        sql,params = order_sources(selected,args)
        source += ' JOIN ('+sql+') r ON r.shop_id=o.shop_id AND r.order_id=o.amazon_order_id'
    for a in selected:
        clause = 'o.shop_id=%s AND o.marketplace_id=%s'
        params.extend((a.id,a.market))
        if 'business_report' not in args and args.get('has_refund') == '1':
            # 普通订单页沿用财务流水的记账判定。报表跳转只认日报冻结的退款。
            clause += f""" AND EXISTS (SELECT 1 FROM amazon_finance_events e
                JOIN amazon_finance_entries l USING(scope_id,transaction_id)
                WHERE e.scope_id=%s AND e.order_id=o.amazon_order_id COLLATE utf8mb4_bin
                  AND e.kind='Refund' AND ({TRANSACTION_BUCKET})='booked')"""
            params.append(a.scope)
        if first:
            clause += ' AND o.purchase_date>=%s'
            params.append(bounds(first,zone=a.zone)[0])
        if last:
            clause += ' AND o.purchase_date<%s'
            params.append(bounds(last,zone=a.zone)[1])
        clauses.append('('+clause+')')
    return source, '('+' OR '.join(clauses)+')' if clauses else '0',params


def _filters(stores,args):
    source,where,params = _scope(stores,args)
    for field,expr in [('amazon_order_id','o.amazon_order_id=%s'),('buyer_name','LOCATE(%s,o.buyer_name)>0'),
                       ('fulfillment','o.fulfillment_channel=%s')]:
        value = args.get(field,'').strip()
        if value:
            where += ' AND '+expr
            params.append(value)
    sku,key = args.get('sku','').strip(),args.get('q','').strip()
    item = """SELECT 1 FROM amazon_order_items i """+JOIN_PRODUCT+""" WHERE i.shop_id=o.shop_id
        AND i.amazon_order_id=o.amazon_order_id AND i.marketplace_id=o.marketplace_id """
    if sku:
        where += ' AND EXISTS ('+item+' AND BINARY i.seller_sku=BINARY %s)'
        params.append(sku)
    if key:
        where += ' AND (LOCATE(%s,o.amazon_order_id)>0 OR EXISTS ('+item+"""AND
            (LOCATE(%s,i.seller_sku)>0 OR LOCATE(%s,i.asin)>0 OR LOCATE(%s,i.title)>0
             OR LOCATE(%s,p.declare_name_cn)>0 OR LOCATE(%s,p.product_name)>0)))"""
        params.extend([key]*6)
    return source,where,params


def _items(cur,rows,stores):
    grouped = defaultdict(list)
    keys = [(r['shop_id'],r['amazon_order_id']) for r in rows]
    placeholders = ','.join(['(%s,%s)']*len(keys))
    cur.execute(f"""SELECT {ITEMS} FROM amazon_order_items i {JOIN_PRODUCT}
        JOIN amazon_orders o ON o.shop_id=i.shop_id AND o.amazon_order_id=i.amazon_order_id
          AND o.marketplace_id=i.marketplace_id
        LEFT JOIN amazon_listings l ON l.shop_id=i.shop_id AND BINARY l.marketplace_id=BINARY i.marketplace_id
          AND BINARY l.sku=BINARY i.seller_sku AND BINARY l.asin=BINARY i.asin AND l.is_deleted=0
        WHERE (i.shop_id,i.amazon_order_id) IN ({placeholders}) ORDER BY i.id""",
        tuple(x for pair in keys for x in pair))
    for item in cur.fetchall():
        grouped[item['shop_id'],item['amazon_order_id']].append(item)
    for row in rows:
        a = stores[row['shop_id']]
        row.update(shop_name=a.name,zone=a.zone.key)
        for key in ('purchase_date','last_update_date','earliest_ship_date','latest_ship_date','latest_delivery_date'):
            if key in row:
                row[key] = _stamp(row[key],a.zone)
        for key in ('sync_time','items_sync_time'):
            row[key] = str(row[key]) if row[key] else None
        items = grouped[a.id,row['amazon_order_id']]
        row.update(items=items,item_count=len(items),quantity=sum(i['quantity_ordered'] or 0 for i in items))


def _shipment_state(row, shipments):
    """按实发商品比对。财务经常没有行号，按同一账号订单内 SKU 和 ASIN 对齐，绝不按金额猜测。"""
    if not shipments:
        return '有入账'
    if row['order_status'] in ('Pending','Unshipped','PendingAvailability'):
        return '发货待更新'
    if (row['is_replacement_order'] and row['replaced_order_id'] and
            row['replaced_order_id']!=row['amazon_order_id'] and row['order_total_amount'] in (None,0)
            and all(line['zero_replacement'] for line in shipments)):
        return '零额补发'
    expected,actual = Counter(),Counter()
    for item in row['items']:
        if item['quantity_shipped']:
            expected[item['seller_sku'],item['asin']] += item['quantity_shipped']
    for line in shipments:
        key = line['sku'],line['asin']
        if not all(key) or not line['quantity'] or line['price_issue']:
            return '待核对'
        actual[key] += line['quantity']
    if actual == expected:
        return '已匹配' if row['order_status']=='Shipped' else '部分匹配'
    return '待核对' if actual-expected else '部分匹配'


def _finance(cur,rows,stores,detail):
    # 与店铺财务“全部订单”共用原交易日分类。已放款副本及待核对流水不计入金额。
    keys = [(stores[r['shop_id']].scope,r['amazon_order_id']) for r in rows]
    placeholders = ','.join(['(%s,%s)']*len(keys))
    params = tuple(x for pair in keys for x in pair)
    # 独立读取发货数量，不能和一对多的费用拆分连接后相乘。
    cur.execute(f"""SELECT e.scope_id,e.order_id,i.sku,i.asin,i.quantity,i.price_issue,i.zero_replacement
        FROM amazon_finance_events e JOIN amazon_finance_order_items i
          ON i.scope_id=e.scope_id AND i.transaction_id=e.transaction_id
        WHERE (e.scope_id,e.order_id) IN ({placeholders}) AND e.kind='Shipment'
          AND ({TRANSACTION_EVENT})='booked'""",params)
    shipments = defaultdict(list)
    for entry in cur.fetchall():
        shipments[entry['scope_id'],entry['order_id']].append(entry)
    cur.execute(f"""SELECT e.scope_id,e.order_id,e.kind,e.currency,e.posted_at,e.status,
        l.category,l.amount,({TRANSACTION_BUCKET}) bucket
        FROM amazon_finance_events e JOIN amazon_finance_entries l
          ON l.scope_id=e.scope_id AND l.transaction_id=e.transaction_id
        WHERE (e.scope_id,e.order_id) IN ({placeholders})
        ORDER BY e.posted_at DESC,e.transaction_id,l.line_no""",params)
    grouped = defaultdict(list)
    for line in cur.fetchall():
        grouped[line.pop('scope_id'),line.pop('order_id')].append(line)
    for row,key in zip(rows,keys):
        booked,totals = [],defaultdict(int)
        unknown = False
        for line in grouped[key]:
            if line['bucket']=='unknown':
                unknown = True
            if line['bucket']!='booked':
                continue
            line['posted_at'] = stores[row['shop_id']].local(line['posted_at']).isoformat(timespec='seconds')
            totals[line['currency']] += line['amount']
            booked.append(line)
        row['finance_status'] = ('待核对' if unknown else '有退款' if any(x['kind']=='Refund' for x in booked)
                                 else _shipment_state(row,shipments[key]) if booked
                                 else '无流水' if row['order_status']=='Canceled' else '待入账')
        if detail:
            row.update(finance_lines=booked,finance_totals=dict(totals))


def read(args, *, oid=None, finance=False, can_sync=False):
    if args.get('has_refund','') not in ('', '0', '1'):
        raise ValueError('无效退款筛选')
    refunded = args.get('has_refund') == '1'
    if refunded and 'business_report' not in args and not finance:
        raise DomainError('缺少财务流水查看权限', 403)
    with transaction() as cur:
        stores = _choices(cur)
        page = 1 if oid else max(1,int(args.get('page',1)))
        size = 1 if oid else min(500,max(1,int(args.get('page_size',20))))
        counts = {}
        source = 'amazon_orders o'
        columns = COLUMNS
        if oid:
            columns += EXTRA
            sid = int(args['shop_id'])
            if sid not in stores:
                raise ValueError('未找到店铺')
            where,params = 'o.shop_id=%s AND o.marketplace_id=%s AND o.amazon_order_id=%s',[sid,stores[sid].market,oid]
        else:
            source,where,params = _filters(stores,args)
            if 'business_report' in args and refunded:
                columns += ',r.refund AS report_refund'
            cur.execute('SELECT o.order_status,COUNT(*) n FROM '+source+' WHERE '+where+
                        ' GROUP BY o.order_status',tuple(params))
            counts = {r['order_status'] or 'Unknown':r['n'] for r in cur.fetchall()}
            status = args.get('order_status','')
            if status:
                if status not in STATES.values():
                    raise ValueError('无效状态')
                where += ' AND o.order_status=%s'
                params.append(status)
        sql = 'SELECT '+columns+' FROM '+source+' WHERE '+where
        cur.execute(sql+' ORDER BY o.purchase_date DESC,o.shop_id DESC,o.amazon_order_id DESC LIMIT %s OFFSET %s',
                    tuple(params+[size,0 if oid else (page-1)*size]))
        rows = list(cur.fetchall())
        if rows:
            _items(cur,rows,stores)
            if finance:
                _finance(cur,rows,stores,bool(oid))
        if oid:
            if not rows:
                return None
            rows[0]['runs'] = _runs(cur,[stores[sid].scope],oid) if can_sync else []
            return rows[0]
        return dict(list=rows,total=counts.get(status,0) if status else sum(counts.values()),
                    page=page,page_size=size,counts=counts,shops=_options(stores),
                    can_finance=finance,can_sync=can_sync)


def _runs(cur,scopes,oid=None):
    if not scopes:
        return []
    clause = ' AND amazon_order_id=%s' if oid else ''
    cur.execute("""SELECT id,scope_id,mode,status,started_at,finished_at,fetched,saved,failed,
        from_utc,to_utc FROM amazon_order_sync_runs WHERE scope_id IN %s"""+clause+' ORDER BY id DESC LIMIT 40',
        (tuple(scopes),oid) if oid else (tuple(scopes),))
    result = list(cur.fetchall())
    for row in result:
        if isinstance(scopes,dict):
            row['shop_name'] = scopes[row['scope_id']]
        row.pop('scope_id')
        for field in ('started_at','finished_at','from_utc','to_utc'):
            if row[field]:
                row[field] = row[field].replace(tzinfo=timezone.utc).astimezone(BJ).strftime('%Y-%m-%d %H:%M:%S')
    return result


def runs():
    with transaction() as cur:
        return _runs(cur,{a.scope:a.name for a in _choices(cur).values()})
