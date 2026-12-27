"""竞品只读查询，范围由统一入口校验。"""


def query(cur,name,scope):
    shop=scope['shop']
    market=scope['market']
    asin=scope['asin']
    skus=scope['skus']
    marks=scope['marks']
    end=scope['end']
    prefix=[]
    if name=='read_competitor_prices':
        sql=f"""SELECT DISTINCT t.asin AS bound_asin,p.asin AS sampled_asin,t.record_date,p.price,p.prime_price
            FROM amazon_listing_competitors b JOIN amazon_listings l ON l.id=b.listing_id AND l.shop_id=b.shop_id
            AND BINARY l.marketplace_id=BINARY b.marketplace_id AND BINARY l.asin=BINARY b.source_asin AND l.is_deleted=0
            JOIN sellersprite_competitor_tasks t ON BINARY t.asin=BINARY b.competitor_asin AND t.marketplace='US'
            JOIN sellersprite_competitor_files f ON f.id=t.latest_file_id AND f.task_id=t.id AND f.status='imported'
            JOIN sellersprite_competitor_products p ON p.file_id=f.id AND p.task_id=t.id AND p.asin=COALESCE(t.selected_asin,t.asin)
            WHERE b.shop_id=%s AND b.marketplace_id=%s AND BINARY b.source_asin=%s AND BINARY l.sku IN ({marks})
            AND t.period='last30days' AND t.status='completed' AND t.record_date<=%s
            ORDER BY t.record_date DESC,t.asin,p.asin"""
        args=(shop,market,asin,*skus,end)
    cur.execute(sql+' LIMIT 10001',args)
    rows=cur.fetchall()
    return [*prefix,*rows]
