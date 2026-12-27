"""入库与货件只读查询，范围由统一入口校验。"""


def query(cur,name,scope):
    shop=scope['shop']
    market=scope['market']
    asin=scope['asin']
    skus=scope['skus']
    marks=scope['marks']
    prefix=[]
    if name=='read_inbound_plans':
        sql=f"""SELECT v.sku,p.inbound_plan_id,p.name,p.status,p.created_at,p.sync_time,
            v.plan_quantity,v.allocated_quantity,v.packed_quantity,v.pending_quantity
            FROM v_inbound_plan_skus v JOIN amazon_inbound_plans p
            ON p.shop_id=v.shop_id AND p.inbound_plan_id=v.inbound_plan_id
            WHERE p.shop_id=%s AND p.marketplace_id=%s AND BINARY v.asin=%s AND BINARY v.sku IN ({marks})
            ORDER BY p.created_at DESC,p.inbound_plan_id,v.sku"""
        args=(shop,market,asin,*skus)
    elif name=='read_shipments':
        sql=f"""SELECT v.sku,v.inbound_plan_id,v.shipment_id,v.shipment_confirmation_id,v.status,
            v.destination_warehouse_id,v.allocated_quantity,v.packed_quantity,v.quantity,s.sync_time
            FROM v_inbound_shipment_skus v JOIN amazon_inbound_plans p
            ON p.shop_id=v.shop_id AND p.inbound_plan_id=v.inbound_plan_id
            JOIN amazon_inbound_shipments s ON s.shop_id=v.shop_id AND s.shipment_id=v.shipment_id
            AND s.inbound_plan_id=p.inbound_plan_id
            WHERE p.shop_id=%s AND p.marketplace_id=%s AND BINARY v.asin=%s AND BINARY v.sku IN ({marks})
            ORDER BY p.created_at DESC,v.shipment_id,v.sku"""
        args=(shop,market,asin,*skus)
    cur.execute(sql+' LIMIT 10001',args)
    rows=cur.fetchall()
    return [*prefix,*rows]
