"""个人会话和任务共用的所有者与当前商品权限校验。"""
from services.ai import database
from services.ai.core.codec import digest
from services.ai.conversations import conversation_store
from services.ai.workspace import access, products
from core.validation import DomainError, positive_id


def scope_filter(actor, codes, *, scope=None):
    scope = scope or access.for_actor(actor)
    predicate, args = access.predicate(actor, codes, scope=scope)
    # 只要会话中任何一项历史资料失去权限，整段历史和摘要一起隐藏。
    shops = scope.condition('ss.shop_id') if 'ai_chat:view_all' in codes else '0=1'
    shop_filter=f'NOT EXISTS (SELECT 1 FROM ai_chat_shops ss WHERE ss.conversation_id=c.id AND NOT ({shops})) AND '
    return shop_filter+"""c.owner_user_id=%s AND c.state<>'deleted' AND NOT EXISTS (
        SELECT 1 FROM ai_chat_products b LEFT JOIN amazon_listings l ON l.id=b.product_id AND l.is_deleted=0
        WHERE b.conversation_id=c.id AND (l.id IS NULL OR BINARY l.asin<>BINARY b.asin OR NOT (""" + predicate + ')))', [actor,*args]


def require(actor, sid, permission='ai_chat:use'):
    codes=access.authorize(actor,permission)
    where,args=scope_filter(actor,codes)
    with database.transaction() as cur:
        cur.execute('SELECT c.* FROM ai_conversations c WHERE c.id=%s AND '+where,
                    (positive_id(sid,'会话'),*args))
        row=cur.fetchone()
        if not row:raise DomainError('会话不可用',404)
        if invalid_accounts(cur,[row['id']]):raise DomainError('店铺或商品账户已变化，请新建对话',403)
    return row


def invalid_accounts(cur,ids):
    """每页集中核对历史引用的账户指纹，避免流式轮询逐件重复连接。"""
    if not ids:return set()
    marks=','.join(['%s']*len(ids))
    cur.execute("""SELECT b.conversation_id,b.account_scope,s.id,s.credential_group_id,s.region,s.marketplace_id,s.ads_profile_id,b.asin
        FROM ai_chat_products b LEFT JOIN amazon_listings l ON l.id=b.product_id AND BINARY l.asin=BINARY b.asin
        LEFT JOIN amazon_shops s ON s.id=l.shop_id AND s.status=1 AND BINARY s.marketplace_id=BINARY l.marketplace_id
        WHERE b.conversation_id IN ("""+marks+""")
        UNION ALL SELECT b.conversation_id,b.account_scope,s.id,s.credential_group_id,s.region,s.marketplace_id,s.ads_profile_id,NULL
        FROM ai_chat_shops b LEFT JOIN amazon_shops s ON s.id=b.shop_id AND s.status=1
        WHERE b.conversation_id IN ("""+marks+')',tuple(ids+ids))
    invalid=set()
    for record in cur.fetchall():
        sid=record.pop('conversation_id')
        expected=record.pop('account_scope')
        if not record['id']:
            invalid.add(sid)
            continue
        if record['asin']:actual=conversation_store.scope(record)[1]
        else:
            record.pop('asin')
            actual=digest(record)
        if actual!=expected:invalid.add(sid)
    return invalid


def targets(actor, identifiers):
    if not isinstance(identifiers,list) or len(identifiers)>10:raise DomainError('每次最多选择10个商品')
    if not identifiers:return []
    ids=[positive_id(i,'商品') for i in identifiers]
    allowed,args=access.predicate(actor,access.authorize(actor))
    with database.transaction() as cur:
        cur.execute(products.SELECT+' AND '+allowed+' AND l.id IN ('+','.join(['%s']*len(ids))+''')
            AND s.region='na' AND s.marketplace_id='ATVPDKIKX0DER'
            AND NOT EXISTS (SELECT 1 FROM amazon_listings other WHERE other.shop_id=l.shop_id
              AND BINARY other.marketplace_id=BINARY l.marketplace_id AND BINARY other.asin=BINARY l.asin
              AND other.id<>l.id AND other.is_deleted=0 AND COALESCE(LOWER(other.parentage_level),'')<>'parent')''',tuple([*args,*ids]))
        index={r['product_id']:r for r in cur.fetchall()}
        rows=[products.finish(cur,index.get(i)) for i in ids]
    if len(set(ids))!=len(ids):raise DomainError('请勿重复选择商品')
    for row in rows:
        if row['shop_status']!=1:raise DomainError('店铺已停用',409)
    return rows


def task_target(task,session):
    """任务范围取自原始提问；切换商品不会改变旧方案的执行对象。"""
    if task['actor_id']!=session['owner_user_id']:raise DomainError('任务身份不一致',403)
    with database.transaction() as cur:
        if task['task_type']=='execute':
            cur.execute('SELECT t.* FROM ai_tasks t JOIN ai_plans p ON p.task_id=t.id WHERE p.id=%s AND t.conversation_id=%s',
                        (task['plan_id'],session['id']))
            task=cur.fetchone()
            if not task or task['actor_id']!=session['owner_user_id']:raise DomainError('方案来源不一致',403)
        cur.execute('SELECT * FROM ai_messages WHERE id=%s AND conversation_id=%s AND task_id=%s',
                    (task['user_message_id'],session['id'],task['id']))
        payload=conversation_store.checked(cur.fetchone(),'payload_json','payload_hash')
    rows=targets(task['actor_id'],payload['product_ids'])
    if [r['scope_key'] for r in rows]!=payload['boundaries']:raise DomainError('商品范围已变化',409)
    if task['chat_mode']=='proposal' and (len(rows)!=1 or rows[0]['scope_key']!=task['product_scope']):
        raise DomainError('方案商品不一致',409)
    return {**(rows[0] if rows else {'id':None,'shop_status':1}),'targets':rows,
            'current_conversation_id':session['id'],'question_payload':payload}


def record_reference(values):
    with database.transaction() as cur:
        if 'task_id' in values:
            cur.execute("SELECT conversation_id,task_type FROM ai_tasks WHERE id=%s AND task_type IN ('chat','execute')",
                        (positive_id(values['task_id'],'任务'),))
        else:
            cur.execute("""SELECT t.conversation_id,t.task_type FROM ai_plans p
                JOIN ai_tasks t ON t.id=p.task_id WHERE p.id=%s AND t.task_type='chat'""",
                        (positive_id(values['plan_id'],'方案'),))
        ref=cur.fetchone()
    if not ref:raise DomainError('任务不可用',404)
    return ref
