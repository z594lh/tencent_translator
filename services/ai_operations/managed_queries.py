"""托管商品目录及最近优化详情。"""
from services.permissions.shop_scope import current as shop_scope
from services.ai import database
from services.ai.providers import registry as models
from core.validation import DomainError, positive_id
from services.ai_operations.managed_store import serialize_target, ownership_summary


def listing(params):
    """分页查询托管商品、当前保留观察和最近会话运行。"""
    page=positive_id(params.get('page',1),'页码')
    if page>100000:raise DomainError('页码过大')
    keyword=str(params.get('keyword','')).strip()[:100]
    where,args=shop_scope().condition('m.shop_id'),[]
    if params.get('shop_id'):
        where+=' AND m.shop_id=%s';args.append(positive_id(params['shop_id'],'店铺'))
    if params.get('enabled') in ('1','0'):
        where+=' AND m.enabled=%s';args.append(int(params['enabled']))
    if keyword:
        where+=''' AND (m.asin LIKE %s OR s.shop_name LIKE %s OR EXISTS (
            SELECT 1 FROM amazon_listings l LEFT JOIN product_sales p ON p.shop_id=l.shop_id AND p.listing_id=l.id AND p.seller_sku=l.sku COLLATE utf8mb4_bin
            WHERE l.shop_id=m.shop_id AND BINARY l.marketplace_id=BINARY m.marketplace_id AND BINARY l.asin=BINARY m.asin
            AND (l.sku LIKE %s OR p.product_name LIKE %s)))'''
        args += ['%'+keyword+'%']*4
    with database.transaction() as cur:
        cur.execute('SELECT COUNT(*) n FROM ai_operation_managed_asins m JOIN amazon_shops s ON s.id=m.shop_id WHERE '+where,args)
        total=cur.fetchone()['n']
        cur.execute('''SELECT m.*,s.shop_name FROM ai_operation_managed_asins m JOIN amazon_shops s ON s.id=m.shop_id
            WHERE '''+where+' ORDER BY m.id DESC LIMIT 20 OFFSET %s',(*args,(page-1)*20))
        items=[serialize_target(row) for row in cur.fetchall()]
        # 人员一次批量读取，避免逐条查名，也兼容隔离验证的MySQL临时用户表。
        people_ids={int(row[key]) for row in items for key in ('actor_id','executor_user_id') if row.get(key)}
        people={}
        if people_ids:
            cur.execute('SELECT id,nickname,username,status FROM users WHERE id IN ('+','.join(['%s']*len(people_ids))+')',tuple(people_ids))
            people={str(user['id']):user for user in cur.fetchall()}
        for row in items:
            ai,initiator=people.get(row.get('executor_user_id'),{}),people.get(row['actor_id'],{})
            row.update(executor_name=ai.get('nickname') or ai.get('username'),executor_status=ai.get('status'),
                       initiated_by_name=initiator.get('nickname') or initiator.get('username'))
            cur.execute('''SELECT l.sku,l.main_image_url,l.item_name,
                (SELECT MIN(p.product_name) FROM product_sales p WHERE p.shop_id=l.shop_id AND p.listing_id=l.id AND p.seller_sku=l.sku COLLATE utf8mb4_bin) product_name
                FROM amazon_listings l WHERE l.shop_id=%s AND l.marketplace_id=%s AND BINARY l.asin=BINARY %s
                AND l.is_deleted=0 AND COALESCE(LOWER(l.parentage_level),'')<>'parent' ORDER BY l.sku LIMIT 201''',
                (row['shop_id'],row['marketplace_id'],row['asin']))
            products=cur.fetchall();row.update(products=products,product_name=next((p['product_name'] for p in products if p['product_name']),None),
                main_image_url=next((p['main_image_url'] for p in products if p['main_image_url']),None),skus=[p['sku'] for p in products])
            from .optimization_history import latest
            row['latest_run']=latest(cur,row['id'])
            cur.execute('''SELECT COUNT(*) n FROM ai_executions e
                WHERE e.shop_id=%s AND e.marketplace_id=%s AND BINARY e.asin=BINARY %s
                AND EXISTS(SELECT 1 FROM ai_plans p WHERE p.id=e.plan_id
                    AND JSON_UNQUOTE(JSON_EXTRACT(CASE WHEN JSON_VALID(p.prompt_json) THEN p.prompt_json ELSE '{}' END,'$.conversation.protocol'))='native-tools-v1')
                AND e.runtime_mode='real' AND e.status='confirmed' AND NOT EXISTS (
                    SELECT 1 FROM ai_executions n WHERE n.resource_key=e.resource_key
                    AND n.runtime_mode='real' AND n.id>e.id AND n.status IN ('confirmed','submitted','submitting','pending','unknown','issues')) ''',(row['shop_id'],row['marketplace_id'],row['asin']))
            row['active_observation_count']=cur.fetchone()['n']
            row['ownership']=ownership_summary(cur,row,products)
            row['ownership_consistent']=bool(row.get('executor_user_id') and row['ownership'] and all(
                str(owner['scheduled_owner_id'] if owner['has_scheduled'] else owner['current_owner_id'])==row['executor_user_id']
                for owner in row['ownership']))
        return {'list':items,'total':total,'page':page,'schedule':{'timezone':'Asia/Shanghai','time':'18:30','runtime_mode':'real',
                'analysis_provider':models.resolve('daily')['provider'],'execution_mode':'real'}}
