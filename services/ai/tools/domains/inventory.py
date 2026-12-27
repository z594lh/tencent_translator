"""库存只读查询，范围由统一入口校验。"""
import json


def query(cur,name,scope):
    asin=scope['asin']
    skus=scope['skus']
    account=scope['account']
    marks=scope['marks']
    prefix=[]
    if name=='read_inventory_history':
        sql=f"""SELECT b.snapshot_date,b.data_at,r.sku,r.fnsku,
            JSON_UNQUOTE(JSON_EXTRACT(r.payload,'$.available')) available,
            JSON_UNQUOTE(JSON_EXTRACT(r.payload,'$.inbound_quantity')) inbound,
            JSON_EXTRACT(r.payload,'$.age_buckets') age_buckets
            FROM fba_storage_analysis_rows r JOIN fba_storage_analysis_batches b ON b.id=r.batch_id
            WHERE b.shop_id=%s AND b.marketplace_id=%s AND b.credential_group_id=%s AND b.region=%s
            AND b.kind='health' AND b.data_at IS NOT NULL AND BINARY r.asin=%s AND BINARY r.sku IN ({marks})
            ORDER BY b.snapshot_date DESC,b.id DESC,r.id"""
        args=(*account,asin,*skus)
    cur.execute(sql+' LIMIT 10001',args)
    rows=cur.fetchall()
    for row in rows:
        row['age_buckets']=json.loads(row['age_buckets'] or 'null')
    return [*prefix,*rows]
