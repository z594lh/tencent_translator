"""库存历史仅返回当前账户、当前商品授权范围内的实际观测。"""
import json


def query(cur,name,scope):
    marks = scope['marks']
    shop,market,credential,region = scope['account']
    keys = (scope['asin'],*scope['skus'])
    cur.execute(f"""SELECT b.snapshot_date,b.data_at,r.sku,r.fnsku,i.catalog_state,i.listing_issue,
        JSON_UNQUOTE(JSON_EXTRACT(r.payload,'$.available')) available,
        JSON_UNQUOTE(JSON_EXTRACT(r.payload,'$.inbound_quantity')) inbound,
        JSON_EXTRACT(r.payload,'$.age_buckets') age_buckets,
        JSON_UNQUOTE(JSON_EXTRACT(r.payload,'$.age_snapshot_date')) age_snapshot_date
        FROM fba_storage_analysis_rows r JOIN fba_storage_analysis_batches b ON b.id=r.batch_id
        JOIN v_inventory_classified i ON i.shop_id=b.shop_id AND BINARY i.marketplace_id=b.marketplace_id
          AND BINARY i.seller_sku=r.sku AND BINARY i.asin=r.asin AND BINARY i.fn_sku=r.fnsku
          AND i.catalog_state<>'history'
        WHERE b.shop_id=%s AND b.marketplace_id=%s AND b.credential_group_id=%s AND b.region=%s
        AND b.kind='health' AND b.data_at IS NOT NULL AND BINARY r.asin=%s AND BINARY r.sku IN ({marks})
        ORDER BY b.snapshot_date DESC,b.id DESC,r.id LIMIT 10001""",(shop,market,credential,region,*keys))
    result = {}
    for r in cur.fetchall():
        r['age_buckets'] = json.loads(r['age_buckets'] or 'null')
        r['source'] = 'health'
        result.setdefault((r['snapshot_date'],r['sku'],r['fnsku']),r)
    cur.execute(f"""SELECT d.snapshot_date,d.observed_at data_at,d.seller_sku sku,d.fn_sku fnsku,
        d.available,d.inbound,d.reserved,d.unsellable,i.catalog_state,i.listing_issue FROM amazon_inventory_daily d
        JOIN v_inventory_classified i ON i.shop_id=d.shop_id AND i.binding_key=d.binding_key
          AND i.seller_sku=d.seller_sku AND BINARY i.asin=d.asin AND BINARY i.fn_sku=d.fn_sku
          AND i.catalog_state<>'history'
        WHERE d.shop_id=%s AND i.marketplace_id=%s AND BINARY d.asin=%s
        AND BINARY d.seller_sku IN ({marks}) ORDER BY d.snapshot_date DESC,d.seller_sku LIMIT 10001""",
        (shop,market,*keys))
    for r in cur.fetchall():
        key = r['snapshot_date'],r['sku'],r['fnsku']
        result.setdefault(key,dict(age_buckets=None,age_snapshot_date=None)).update(r,source='inventory_daily')
    return sorted(result.values(),key=lambda r:(r['snapshot_date'],r['sku'],r['fnsku'] or ''),reverse=True)[:10001]
