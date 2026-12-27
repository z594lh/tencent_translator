"""个人消息与后台任务原子入队。"""
from services.ai import database
import re
from services.ai.conversations import personal_access
from services.ai.providers import registry as models
from services.ai.providers.contracts import Failure
from services.ai.tasks import chat_tasks
from services.ai.conversations import conversation_store
from services.ai.core.codec import dumps, digest
from services.ai.workspace import products, access
from services.listing_performance.common import DomainError,positive_id
from . import sessions, images


def send(actor,body,*,origin_plan_id=None):
    access.authorize(actor)
    if not isinstance(body,dict) or body.get('confirm_ai') is not True:raise DomainError('请确认发送')
    text=body.get('text','')
    if not isinstance(text,str) or len(text)>4000 or any(ord(c)<32 and c not in '\n\t' for c in text):raise DomainError('提问格式错误或超过4000字符')
    token=body.get('request_token')
    if not isinstance(token,str) or not re.fullmatch('[a-f0-9]{32}',token):raise DomainError('发送标识无效')
    mode=body.get('mode','discussion')
    rows=personal_access.targets(actor,body.get('product_ids',[]))
    if body.get('shop_id'):raise DomainError('店铺汇总入口已关闭，请重新选择 ASIN')
    if mode not in ('discussion','proposal') or (mode=='proposal' and len(rows)!=1):raise DomainError('生成方案需指定一个商品')
    ids=body.get('images',[])
    if not text.strip() and not ids:raise DomainError('请输入问题或添加图片')
    sid=positive_id(body['session_id'],'会话') if body.get('session_id') else None
    if sid:personal_access.require(actor,sid)
    if body.get('retry_summary_id'):raise DomainError('请刷新页面后单独补试摘要',409)
    try:
        spec=models.resolve('proposal' if mode=='proposal' else 'personal',selection=body.get('model_id'),images=bool(ids))
    except Failure as error:
        raise DomainError(str(error),422) from None
    payload={'model_id':spec['provider']+'/'+spec['model'],'engine':'native-tools-v1','source':'human','actor_id':actor,'text':text,'mode':mode,'images':ids,
             'product_ids':[str(r['product_id']) for r in rows],'boundaries':[r['scope_key'] for r in rows],
             'products':[products.public(r) for r in rows],'original_session':sid}
    online=chat_tasks.health()['online']
    if origin_plan_id is not None:
        payload['origin_plan_id']=str(origin_plan_id)
    with database.transaction(True) as cur:
        cur.execute("SELECT COALESCE(NULLIF(nickname,''),username) name FROM users WHERE id=%s AND status=1 AND account_type='human' FOR UPDATE",(actor,))
        user=cur.fetchone()
        if not user:raise DomainError('用户不可用',403)
        cur.execute('SELECT * FROM ai_tasks WHERE request_token=%s',(token,))
        old=cur.fetchone()
        if old:
            if old['actor_id']!=actor or old['task_type']!='chat':raise DomainError('发送标识冲突',409)
            personal_access.require(actor,old['conversation_id'])
            cur.execute('SELECT * FROM ai_messages WHERE id=%s',(old['user_message_id'],))
            saved=conversation_store.checked(cur.fetchone(),'payload_json','payload_hash')
            if any(saved.get(k)!=v for k,v in payload.items() if k!='products'):raise DomainError('发送标识对应其他问题',409)
            return {'id':str(old['id']),'conversation_id':str(old['conversation_id']),'reused':True}
        if not online:raise DomainError('AI 后台未在线，草稿已保留',503)
        if origin_plan_id is not None:
            cur.execute("""SELECT t.id FROM ai_approval_rechecks r JOIN ai_tasks t ON t.id=r.task_id
                WHERE r.origin_plan_id=%s AND r.actor_id=%s AND t.status IN ('queued','running') LIMIT 1""",
                (origin_plan_id,actor))
            if cur.fetchone():raise DomainError('该方案已有重新分析任务，请查看个人助手',409)
        for row in sorted(rows,key=lambda r:r['shop_id']):
            products.lock_current(cur,row)
        if sid:
            cur.execute("SELECT scope_key FROM ai_conversations WHERE id=%s AND owner_user_id=%s AND state='active' FOR UPDATE",(sid,actor))
            row=cur.fetchone()
            if not row:raise DomainError('会话不可发送',409)
            key=row['scope_key']
            cur.execute("SELECT COUNT(*) n FROM ai_tasks WHERE conversation_id=%s AND status IN ('running','queued')",(sid,))
            if cur.fetchone()['n']>=10:raise DomainError('当前会话排队已满',409)
            cur.execute('UPDATE ai_conversations SET updated_at=UTC_TIMESTAMP(3) WHERE id=%s',(sid,))
        else:sid,key=sessions.create(cur,actor,token,text.strip() or '图片分析')
        for row in rows:
            cur.execute("""INSERT INTO ai_chat_products (conversation_id,product_id,account_scope,asin)
                VALUES (%s,%s,%s,%s) ON DUPLICATE KEY UPDATE product_id=VALUES(product_id)""",
                (sid,row['product_id'],row['scope_key'],row['asin']))
        single=rows[0] if len(rows)==1 else {}
        payload['actor_name']=user['name'][:100]
        cur.execute("""INSERT INTO ai_tasks
            (managed_id,conversation_id,scope_key,product_scope,request_token,actor_id,actor_name,chat_mode,message,created_at,available_after)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'等待助手处理',UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))""",
            (single.get('id') if mode=='proposal' else None,sid,key,single.get('scope_key'),token,actor,payload['actor_name'],mode))
        tid=cur.lastrowid
        if origin_plan_id is not None:
            cur.execute("""INSERT INTO ai_approval_rechecks(task_id,origin_plan_id,actor_id,created_at)
                VALUES (%s,%s,%s,UTC_TIMESTAMP(3))""",(tid,origin_plan_id,actor))
        images.bind(cur,actor,ids,tid)
        cur.execute("""INSERT INTO ai_messages (conversation_id,task_id,round_no,event_type,payload_json,payload_hash,created_at)
            VALUES (%s,%s,0,'user_message',%s,%s,UTC_TIMESTAMP(3))""",(sid,tid,dumps(payload),digest(payload)))
        cur.execute('UPDATE ai_tasks SET user_message_id=%s WHERE id=%s',(cur.lastrowid,tid))
        return {'id':str(tid),'conversation_id':str(sid),'reused':False}
