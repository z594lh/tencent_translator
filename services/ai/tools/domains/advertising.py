"""广告只读查询，范围由统一入口校验。"""


def query(cur,name,scope):
    shop=scope['shop']
    asin=scope['asin']
    skus=scope['skus']
    shop_row=scope['shop_row']
    marks=scope['marks']
    prefix=[]
    if name=='read_ad_groups':
        sql=f"""SELECT DISTINCT CAST(c.campaign_id AS CHAR) campaign_id,c.name campaign,
            CAST(g.ad_group_id AS CHAR) group_id,g.name,g.state,g.default_bid,g.synced_at
            FROM amazon_ads_campaigns c JOIN amazon_ads_ad_groups g ON g.campaign_id=c.campaign_id
            JOIN amazon_ads_product_ads a ON a.campaign_id=c.campaign_id AND a.ad_group_id=g.ad_group_id
            WHERE c.shop_id=%s AND c.profile_id=%s AND c.campaign_type='sponsoredProducts'
            AND BINARY a.asin=%s AND BINARY a.sku IN ({marks}) ORDER BY campaign_id,group_id"""
        args=(shop,shop_row['ads_profile_id'],asin,*skus)
    cur.execute(sql+' LIMIT 10001',args)
    rows=cur.fetchall()
    return [*prefix,*rows]
