"""销售与费用只读查询，范围由统一入口校验。"""
import json
from services.selling_prices.resolver import matches_product

DAILY = {
    'read_promotions': 'sales_qty,sales_amount,avg_selling_price',
    'read_sku_profit': '''sales_qty,sales_amount,avg_selling_price,product_cost,fba_fees,platform_fees,
        ad_cost,headway_cost,refund_amount,other_fees,gross_profit,net_profit,profit_margin''',
    'read_headway': 'sales_qty,headway_cost',
}


def _promotions(cur, identity, account):
    cur.execute("""SELECT captured_at,JSON_EXTRACT(payload_json,'$.promotions') offers
        FROM amazon_selling_price_snapshots WHERE shop_id=%s AND marketplace_id=%s AND credential_group_id=%s
        AND region=%s AND status='ready' ORDER BY captured_at DESC,id DESC LIMIT 1""",account)
    snapshot=cur.fetchone()
    if not snapshot:
        return [{'source':'promotion_snapshot','status':'missing'}]
    rows=[]
    for promo in json.loads(snapshot['offers'] or '[]') or []:
        if promo.get('marketplaceId') not in (None,identity['marketplace_id']):
            continue
        selection=promo.get('selection') or {}
        if selection.get('type')!='ITEMS':
            continue
        for item in (selection.get('selectionDetails') or {}).get('items',[]):
            for sku in identity['skus']:
                if matches_product(item,sku,identity['asin']):
                    rows.append({'sku':sku,'benefit':item.get('benefit'),**{k:promo.get(k) for k in
                        ('promotionType','promotionTitle','schedule','status','customerSegments','purchaseRequirements')}})
    return [{'source':'promotion_snapshot','captured_at':snapshot['captured_at'],'selection':'ITEMS','matches':len(rows)},*rows]


def query(cur,name,scope):
    ident=scope['ident']
    shop=scope['shop']
    asin=scope['asin']
    skus=scope['skus']
    account=scope['account']
    marks=scope['marks']
    start=scope['start']
    end=scope['end']
    prefix=[]
    if name in DAILY:
        if name=='read_promotions':
            prefix=_promotions(cur,ident,account)
        sql=f"""SELECT sku,report_date,{DAILY[name]} FROM sku_profit
            WHERE shop_id=%s AND BINARY asin=%s AND BINARY sku IN ({marks})
            AND report_date BETWEEN %s AND %s ORDER BY report_date DESC,sku,id"""
        args=(shop,asin,*skus,start,end)
    cur.execute(sql+' LIMIT 10001',args)
    rows=cur.fetchall()
    return [*prefix,*rows]
