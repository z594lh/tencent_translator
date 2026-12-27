"""AI 运营共享指导。托管绑定决定 AI 归属，发言人始终是实际登录人员。"""
from services.ai import database
import re
from services.ai.workspace.binding import owner
from services.ai.core.codec import dumps, digest
from services.ai.workspace import access
from services.listing_performance.common import DomainError, positive_id
from services.ai.tasks import chat_tasks
from services.ai.conversations import conversation_queries, conversation_store
from services.ai.conversations.protocol import VERSION


def history(managed_id,params):
    """仅返回托管任务的公开问答。旧混合会话的人工消息、摘要及请求原文不下发。"""
    managed,identity=conversation_queries.managed_identity(managed_id)
    key=conversation_store.scope(identity)[1]
    before=positive_id(params['before_id'],'历史游标') if params.get('before_id') else None
    with database.transaction() as cur:
        operator=owner(cur,managed)
        cur.execute("""SELECT t.id,t.created_at,t.status,t.phase,t.message,t.task_type,t.actor_name,
                t.stream_text,t.run_id,r.run_date,r.status run_status,r.trigger_source,
                req.created_at request_time,COALESCE(h.completed_at,t.completed_at) result_time,
                CASE WHEN h.question IS NULL AND JSON_VALID(req.payload_json) THEN
                    CASE WHEN JSON_UNQUOTE(JSON_EXTRACT(req.payload_json,'$.engine'))=%s
                              AND JSON_TYPE(JSON_EXTRACT(req.payload_json,'$.question'))='STRING'
                         THEN JSON_UNQUOTE(JSON_EXTRACT(req.payload_json,'$.question')) END
                END request_question,
                h.question,h.answer,um.payload_json,um.payload_hash
            FROM ai_tasks t
            LEFT JOIN ai_conversations c ON c.id=t.conversation_id
            LEFT JOIN ai_operation_daily_runs r ON r.id=t.run_id AND r.managed_id=t.managed_id
            LEFT JOIN ai_chat_turns h ON h.task_id=t.id AND h.conversation_id=t.conversation_id
                AND (t.task_type!='daily' OR h.source='daily')
            LEFT JOIN ai_messages req ON t.task_type='daily' AND req.task_id=t.id
                AND req.conversation_id=t.conversation_id AND req.round_no=1 AND req.event_type='model_request'
            LEFT JOIN ai_messages um ON um.id=t.user_message_id AND um.task_id=t.id
                AND um.conversation_id=t.conversation_id AND um.event_type='user_message'
            WHERE t.managed_id=%s AND t.scope_key=%s AND c.owner_user_id IS NULL
                AND (t.conversation_id IS NULL OR c.scope_key=t.scope_key)
                AND ((t.task_type='daily' AND r.executor_user_id=%s)
                    OR (t.task_type='chat' AND t.product_scope=t.scope_key AND t.chat_mode='discussion'))
            """+(" AND t.id<%s" if before else "")+" ORDER BY t.id DESC LIMIT 21",
            (VERSION,managed['id'],key,operator['id'],*([before] if before else [])))
        rows=list(cur.fetchall())
    items=[]
    for row in rows[:20]:
        daily=row['task_type']=='daily'
        # 未生成最终问答时只取首轮登记的自然提问，禁止用当前模板或完整上下文补写。
        question=row['question'] or row['request_question']
        if not daily:
            payload=conversation_store.checked(row,'payload_json','payload_hash')
            if payload.get('source')!='operator_guidance' or payload.get('operator_id')!=operator['id']:continue
            question=payload['text']
        items.append({'id':str(row['id']),'daily':daily,'actor':None if daily else row['actor_name'],
                      'time':row['created_at'],'date':row['run_date'],'status':row['status'],
                      'question_time':row['request_time'] if daily else row['created_at'],
                      'result_time':row['result_time'],'trigger_source':row['trigger_source'] if daily else None,
                      'run_id':str(row['run_id']) if daily else None,'run_status':row['run_status'],
                      'question':question,'answer':row['answer'] or (row['stream_text'] if row['status']=='running' else None),
                      'note':row['message'],'phase':row['phase']})
    return {'operator':operator,'asin':managed['asin'],'shop_name':managed['shop_name'],
            'enabled':bool(managed['enabled'] and managed['shop_status']==1),'worker':chat_tasks.health(),
            'items':items[::-1],'before_id':str(rows[19]['id']) if len(rows)>20 else None}


def send(managed_id,actor,body):
    access.authorize(actor,'ai_operations:manage')
    managed,identity=conversation_queries.managed_identity(managed_id)
    if not managed['enabled'] or managed['shop_status']!=1:raise DomainError('托管已暂停，仅可查阅',409)
    with database.transaction() as cur:owner(cur,managed)
    session=conversation_store.open_session(identity)
    return enqueue_guidance(session['id'],managed['id'],body,actor)


def enqueue_guidance(session_id,managed_id,body,actor):
    """只登记托管指导。与每日任务共用账户商品范围，保留真实发言人。"""
    from services.ai.conversations.conversation_queries import require_session
    if not isinstance(body,dict) or set(body)!={'text','request_token','confirm_ai'} or body['confirm_ai'] is not True:
        raise DomainError('请输入问题并确认AI分析可能计费')
    text=body['text'];token=body['request_token']
    if not isinstance(text,str) or not text.strip() or len(text)>4000 or any(ord(c)<32 and c not in '\n\t' for c in text):raise DomainError('问题不能为空、超过4000字符或含控制字符')
    if not isinstance(token,str) or not re.fullmatch('[a-f0-9]{32}',token):raise DomainError('发送标识无效')
    actor=positive_id(actor,'用户')
    from services.ai.workspace import access, products
    access.authorize(actor,'ai_operations:manage')
    session,managed=require_session(session_id)
    if session.get('owner_user_id') or managed['id']!=managed_id:raise DomainError('托管会话不匹配',403)
    with database.transaction(True) as cur:
        current=products.lock_current(cur,managed)
        if current['id']!=managed_id or not current['enabled']:raise DomainError('托管已暂停或变化',409)
        operator=owner(cur,current)
        cur.execute('SELECT * FROM ai_tasks WHERE request_token=%s',(token,))
        old=cur.fetchone()
        if old:
            cur.execute('SELECT * FROM ai_messages WHERE id=%s',(old['user_message_id'],))
            original=cur.fetchone()
            saved=conversation_store.checked(original,'payload_json','payload_hash') if original else {}
            if (old['conversation_id']!=session['id'] or old['actor_id']!=actor or saved.get('text')!=text
                    or saved.get('source')!='operator_guidance' or saved.get('operator_id')!=operator['id']):
                raise DomainError('发送标识已用于其他问题，未重复发起',409)
            return {'id':str(old['id']),'reused':True}
        if session['state']!='active' or str(current['current_conversation_id'])!=str(session['id']):raise DomainError('旧对话只读，请切换到当前对话再提问',409)
        if not chat_tasks.health()['online']:raise DomainError('AI消费者不在线，请先部署/启动独立服务；本次没有登记问题或调用AI',503)
        cur.execute("SELECT COUNT(*) n FROM ai_tasks WHERE conversation_id=%s AND status IN ('queued','running')",(session['id'],))
        if cur.fetchone()['n']>=10:raise DomainError('该对话已有10个待处理问题，请等待或取消排队任务',409)
        cur.execute("SELECT COALESCE(NULLIF(nickname,''),username) name FROM users WHERE id=%s AND status=1 AND account_type='human'",(actor,))
        user=cur.fetchone()
        if not user:raise DomainError('需要有效的人工用户身份',403)
        cur.execute('''INSERT INTO ai_tasks (managed_id,conversation_id,scope_key,product_scope,request_token,actor_id,actor_name,chat_mode,message,created_at,available_after)
            VALUES (%s,%s,%s,%s,%s,%s,%s,'discussion','等待 AI 运营回复',UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))''',
            (managed['id'],session['id'],session['scope_key'],session['scope_key'],token,actor,user['name'][:100]))
        tid=cur.lastrowid
        payload={'engine':'native-tools-v1','text':text,'actor_id':actor,'actor_name':user['name'][:100],
                 'source':'operator_guidance','operator_id':operator['id'],'images':[],'mode':'discussion','execution_policy':'discussion_only'}
        cur.execute('''INSERT INTO ai_messages (conversation_id,task_id,plan_id,round_no,event_type,payload_json,payload_hash,created_at)
            VALUES (%s,%s,NULL,0,'user_message',%s,%s,UTC_TIMESTAMP(3))''',(session['id'],tid,dumps(payload),digest(payload)))
        cur.execute('UPDATE ai_tasks SET user_message_id=%s WHERE id=%s',(cur.lastrowid,tid))
        return {'id':str(tid),'reused':False}
