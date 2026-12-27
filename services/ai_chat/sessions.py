"""会话目录、所有者及商品授权。只在首次发送的事务中创建会话。"""
from services.ai import database
from services.ai.approvals.rules import can_approve
import json
from services.ai.conversations.personal_access import scope_filter, invalid_accounts, require
from services.ai.providers import registry as models
from services.ai.tasks import chat_tasks
from services.ai.core.codec import digest, dumps
from services.ai.workspace import access
from services.listing_performance.common import DomainError, positive_id


def listing(actor,params):
    codes=access.authorize(actor)
    where,args=scope_filter(actor,codes)
    term=str(params.get('q','')).strip()[:100]
    if term:
        where+=""" AND (LOCATE(%s,c.title)>0 OR EXISTS (SELECT 1 FROM ai_chat_turns h
            WHERE h.conversation_id=c.id AND (LOCATE(%s,h.question)>0 OR LOCATE(%s,h.answer)>0))
            OR EXISTS (SELECT 1 FROM ai_chat_products b WHERE b.conversation_id=c.id AND LOCATE(%s,b.asin)>0))"""
        args.extend([term]*4)
    if params.get('asin'):
        where+=' AND EXISTS (SELECT 1 FROM ai_chat_products b WHERE b.conversation_id=c.id AND b.asin=%s)'
        args.append(str(params['asin'])[:10])
    page=positive_id(params.get('page',1),'页码')
    with database.transaction() as cur:
        cur.execute("""SELECT c.id,c.title,c.state,c.pinned,c.updated_at,c.revision,
            (SELECT JSON_EXTRACT(m.payload_json,'$.shop') FROM ai_messages m
             WHERE m.conversation_id=c.id AND m.event_type='user_message' ORDER BY m.id DESC LIMIT 1) shop,
            (SELECT MAX(m.id) FROM ai_messages m WHERE m.conversation_id=c.id
             AND m.event_type IN ('model_response','confirmation_feedback') AND m.id>c.last_read_id) unread,
            (SELECT t.status FROM ai_tasks t WHERE t.conversation_id=c.id ORDER BY t.id DESC LIMIT 1) status,
            (SELECT JSON_EXTRACT(m.payload_json,'$.products') FROM ai_messages m
             WHERE m.conversation_id=c.id AND m.event_type='user_message' ORDER BY m.id DESC LIMIT 1) products
            FROM ai_conversations c WHERE """+where+' ORDER BY c.pinned DESC,c.updated_at DESC,c.id DESC LIMIT 31 OFFSET %s',
            (*args,(page-1)*30))
        page_rows=cur.fetchall()
        invalid=invalid_accounts(cur,[r['id'] for r in page_rows])
        rows=[r for r in page_rows[:30] if r['id'] not in invalid]
        for row in rows:
            row['shop']=json.loads(row['shop'] or 'null')
            row.update(id=str(row['id']),unread=bool(row['unread']),products=json.loads(row['products'] or '[]'))
    return {'viewer_id':str(actor),'list':rows,'has_more':len(page_rows)>30,
            'worker':chat_tasks.health(),'capabilities':{'models':models.choices(),'confirm_execution':can_approve(codes,False)}}


def change(actor,sid,body):
    require(actor,sid)
    if not isinstance(body,dict) or len(body)!=1:raise DomainError('请选择一项会话操作')
    key,value=next(iter(body.items()))
    with database.transaction(True) as cur:
        cur.execute("SELECT id FROM ai_conversations WHERE owner_user_id=%s AND id=%s AND state<>'deleted' FOR UPDATE",(actor,sid))
        if not cur.fetchone():raise DomainError('会话不可用',404)
        if key=='title' and isinstance(value,str) and 0<len(value.strip())<=120:
            cur.execute('UPDATE ai_conversations SET title=%s,title_locked=1 WHERE id=%s',(value.strip(),sid))
        elif key=='pinned' and type(value) is bool:
            cur.execute('UPDATE ai_conversations SET pinned=%s WHERE id=%s',(value,sid))
        elif key=='read':
            cur.execute('''UPDATE ai_conversations SET last_read_id=GREATEST(last_read_id,%s)
                WHERE id=%s AND EXISTS (SELECT 1 FROM ai_messages WHERE conversation_id=%s AND id=%s)''',
                (positive_id(value,'消息'),sid,sid,value))
        elif key=='state' and value in ('active','archived','deleted'):
            cur.execute("SELECT id FROM ai_tasks WHERE conversation_id=%s AND status IN ('queued','running') LIMIT 1",(sid,))
            if cur.fetchone():raise DomainError('请先等待任务结束或停止分析',409)
            cur.execute("""UPDATE ai_conversations SET state=%s,archived_at=IF(%s='active',NULL,UTC_TIMESTAMP(3)),
                        archived_by=IF(%s='active',NULL,%s) WHERE id=%s""",(value,value,value,actor,sid))
        else:raise DomainError('会话操作或内容无效')
    return {'id':str(sid)}


def create(cur,actor,token,title):
    key=digest(['personal',actor,token])
    cur.execute("""INSERT INTO ai_conversations
        (owner_user_id,account_key,scope_key,identity_json,runtime_mode,title,daily_baseline_pending,created_at,updated_at)
        VALUES (%s,%s,%s,%s,'real',%s,0,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))""",
        (actor,key,key,dumps({'owner':actor}),title[:40]))
    return cur.lastrowid,key
