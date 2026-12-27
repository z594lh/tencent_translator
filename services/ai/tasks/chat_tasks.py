"""共享AI持久队列：人工分析、每日优化、确认执行按同ASIN先后串行。"""
from services.ai import database
from services.ai.workspace import run_ledger
import json
import re
import uuid
from services.listing_performance.common import DomainError, positive_id
from services.ai.conversations import conversation_store as messages
from services.ai.core.codec import dumps, digest

TERMINAL={'completed','failed','unknown','cancelled'}


def schema(cur):
    """仅验证新任务及消息结构，不启动消费者或调用模型。"""
    for table,fields in (('ai_model_policies','id,config_json,actor_id,created_at'),
                         ('ai_tasks','id,scope_key,owner_token,input_json,input_hash,user_message_id,task_type,chat_mode,run_id,confirmation_id,scheduled_at,product_scope,stream_text,stream_rev'),
                         ('ai_conversations','owner_user_id,pinned,title_locked,last_read_id'),
                         ('ai_memory_jobs','conversation_id,source_task_id,requested_by,retry_summary_id,state,pending,available_at,updated_at'),
                         ('ai_chat_shops','conversation_id,shop_id,account_scope'),
                         ('ai_chat_products','conversation_id,product_id,account_scope,asin'),
                         ('ai_chat_images','id,owner_user_id,sha256,image_data,preview_data'),
                         ('ai_chat_image_links','task_id,image_id'),
                         ('ai_worker_state','worker_key,owner_token,heartbeat_at,state'),
                         ('ai_messages','conversation_id,task_id,plan_id,round_no,event_type,payload_json,payload_hash'),
                         ('ai_chat_turns','conversation_id,task_id,plan_id,source,question,answer,content_hash'),
                         ('ai_chat_summaries','id,conversation_id,task_id,covered_turn_id,status,usage_json'),
                         ('ai_usage_estimates','source_key,usage_hash,policy_version,currency,amount,actor_id,created_at'),
                         ('ai_prompt_profiles','revision,draft_json,published_version_id'),
                         ('ai_prompt_versions','config_json,config_hash'),
                         ('ai_tools','tool_name,enabled,description,revision'),
                         ('ai_operation_daily_runs','id,managed_id,executor_user_id,status,plan_id,run_date'),
                         ('ai_operation_managed_asins','id,executor_user_id,current_conversation_id,enabled'),
                         ('ai_executions','id,plan_id,action_id,status,receipt_json,verification_json'),
                         ('ai_message_previews','message_id,source_hash,preview_json,preview_hash'),
                         ('ai_model_requests','id,conversation_id,request_snapshot,task_id,plan_id,summary_id,round_no,actor_id,actor_name,scene,provider,model,credential_slot,policy_version,status,usage_json,created_at,completed_at'),
                         ('ai_plans','task_id'),('ai_confirmations','id,plan_hash,task_id')):
        cur.execute('SELECT '+fields+' FROM '+table+' WHERE 1=0')
    cur.execute("""SELECT COLUMN_NAME FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='ai_model_requests' AND IS_NULLABLE='YES'
        AND ((COLUMN_NAME='conversation_id' AND DATA_TYPE='bigint' AND COLUMN_TYPE LIKE '%%unsigned')
          OR (COLUMN_NAME='request_snapshot' AND DATA_TYPE IN ('json','longtext')))""")
    if len(cur.fetchall())!=2:raise DomainError('模型流水结构不完整，请核对第 7.5 阶段迁移',503)


def health():
    """只读消费者心跳；页面打开不伪造在线，不从Web导入启动线程。"""
    with database.transaction() as cur:
        cur.execute("SELECT state,heartbeat_at,TIMESTAMPDIFF(SECOND,heartbeat_at,UTC_TIMESTAMP(3)) age FROM ai_worker_state WHERE worker_key='shared_chat'")
        row=cur.fetchone()
    online=bool(row and row['state']=='running' and 0<=row['age']<90)
    return {'online':online,'last_heartbeat_at':row['heartbeat_at'] if row else None,
            'message':'AI消费者在线' if online else 'AI消费者未启动、已停止或心跳过期，请管理员核对独立AI会话服务；打开对话不计费'}


def checked_task(task_id):
    """按真实会话范围回查任务，知道编号不能跨账户读取。"""
    from services.ai.conversations.conversation_queries import require_session
    with database.transaction() as cur:
        cur.execute('SELECT * FROM ai_tasks WHERE id=%s',(positive_id(task_id,'任务'),))
        task=cur.fetchone()
    if not task:raise DomainError('交互任务不存在',404)
    if task['conversation_id'] is None and task['task_type']=='daily':
        from services.ai.conversations.conversation_queries import managed_identity
        managed,identity=managed_identity(task['managed_id'])
        if messages.scope(identity)[1]!=task['scope_key']:raise DomainError('任务账户范围已变化',409)
        return task,None,managed
    session,managed=require_session(task['conversation_id'])
    if session['scope_key']!=task['scope_key']:raise DomainError('任务账户范围不一致',409)
    if session.get('owner_user_id'):
        from services.ai.conversations import personal_access
        personal_access.require(task['actor_id'],session['id'])
        managed=personal_access.task_target(task,session)
    return task,session,managed


def public(task,current=None):
    """返回阶段/用量/回复，不在轮询中重复返回全套经营档案。"""
    result={key:task.get(key) for key in ('id','conversation_id','user_message_id','actor_id','actor_name','status','phase',
        'message','error_code','stop_requested','report_date','plan_id','created_at','started_at','completed_at',
        'task_type','chat_mode','run_id','confirmation_id','stream_rev','stream_text')}
    for key in ('id','conversation_id','user_message_id','plan_id','run_id','confirmation_id'):
        if result[key] is not None:result[key]=str(result[key])
    if current is None:
        from services.ai.conversations.protocol import native_task
        with database.transaction() as cur:current=native_task(cur,task)
    result['legacy']=not current
    if not current:
        from services.ai.conversations.protocol import LEGACY_MESSAGE
        return {**result,'message':LEGACY_MESSAGE,'result':None,'usage':None,'execution_policy':'unavailable'}
    result['result']=messages.checked(task,'result_json','result_hash') if task.get('result_json') else None
    result['usage']=json.loads(task['usage_json']) if task.get('usage_json') else None
    if task['task_type']=='chat' and result['usage']:
        # 原始输出在每轮审计中按需读取，避免同段大文本在消息列表重复传输。
        for record in result['usage'].get('rounds',[]):
            record.pop('raw_output',None)
    result['execution_policy']='discussion_only' if task.get('chat_mode')=='discussion' else {'chat':'confirm_required','daily':'auto','execute':'explicit_confirmation'}.get(task.get('task_type'),'confirm_required')
    return result


def get(task_id):
    """只读任务状态；刷新不会重复收费或恢复未知请求。"""
    return public(checked_task(task_id)[0])


def fence(cur,task_id,owner,allow_stop=False):
    """每次调用/落库前核对租约和代次，迟到消费者不能覆盖新结果。"""
    cur.execute('SELECT id,conversation_id,status,owner_token,stop_requested,lease_until>UTC_TIMESTAMP(3) lease_valid FROM ai_tasks WHERE id=%s FOR UPDATE',(task_id,))
    row=cur.fetchone()
    if not row or row['status']!='running' or row['owner_token']!=owner or not row['lease_valid']:raise DomainError('任务租约失效，已停止后续步骤；请核对原调用记录',409)
    if row['stop_requested'] and not allow_stop:raise DomainError('用户请求停止后续分析；已发生调用仍可能计费',409)
    return row


def require_running(task,stopping):
    """在收费和真实执行前核对当前租约与消费者退出信号。"""
    with database.transaction(True) as cur:
        fence(cur,task['id'],task['owner_token'])
    if stopping and stopping():raise DomainError('消费者正在停止，未启动后续操作',409)


def phase(task_id,owner,name,note):
    """短事务更新可见阶段，不持有事务等待网络。"""
    with database.transaction(True) as cur:
        fence(cur,task_id,owner)
        cur.execute('UPDATE ai_tasks SET phase=%s,message=%s WHERE id=%s',(name,note[:500],task_id))


def cancel(task_id,actor):
    """排队任务立即取消；已发请求仅停止后续步骤，不承诺撤销计费。"""
    task,session,managed=checked_task(task_id)
    with database.transaction(True) as cur:
        cur.execute('SELECT * FROM ai_tasks WHERE id=%s FOR UPDATE',(task['id'],));row=cur.fetchone()
        if row['status'] not in TERMINAL:
            queued=row['status']=='queued'
            cur.execute('''UPDATE ai_tasks SET stop_requested=1,cancelled_by=%s,
                status=IF(%s,'cancelled',status),phase=IF(%s,'cancelled',phase),
                completed_at=IF(%s,UTC_TIMESTAMP(3),completed_at),message=%s WHERE id=%s''',
                (positive_id(actor,'取消用户'),queued,queued,queued,'排队问题已取消，未调用AI' if queued else '已请求停止后续步骤；正在进行的调用可能已计费',task['id']))
            if queued:run_ledger.cancelled(cur,row)
    return get(task['id'])


def fail(task,code,note,usage=None):
    """保留失败/未知事实，不自动重放收费请求；迟到实例不能覆盖其他任务代次。"""
    with database.transaction(True) as cur:
        cur.execute('SELECT status,owner_token,stop_requested FROM ai_tasks WHERE id=%s FOR UPDATE',(task['id'],))
        row=cur.fetchone()
        if not row or row['status']!='running' or row['owner_token']!=task['owner_token']:return
        state='cancelled' if row['stop_requested'] else 'unknown' if code=='unknown' else 'failed'
        cur.execute('''UPDATE ai_tasks SET status=%s,phase=%s,error_code=%s,message=%s,usage_json=%s,
            completed_at=UTC_TIMESTAMP(3),lease_until=NULL WHERE id=%s''',
            (state,state,code,note[:500],dumps(usage) if usage else None,task['id']))
        run_ledger.failed(cur,task,note)


def claim(personal=None):
    """回收中断任务并领取一项；只要登记过模型请求就标未知，绝不自动重放收费请求。"""
    with database.transaction(True) as cur:
        cur.execute("SELECT * FROM ai_tasks WHERE status='running' AND lease_until<UTC_TIMESTAMP(3) FOR UPDATE")
        for old in cur.fetchall():
            cur.execute("SELECT id FROM ai_messages WHERE task_id=%s AND event_type='model_request' LIMIT 1",(old['id'],))
            sent=bool(cur.fetchone())
            if not sent:
                cur.execute("""SELECT id FROM ai_model_requests WHERE conversation_id=%s
                    AND task_id=%s LIMIT 1""",(old['conversation_id'],old['id']))
                sent=bool(cur.fetchone())
            if not sent:
                cur.execute("""SELECT id FROM ai_chat_summaries WHERE task_id=%s
                    AND status IN ('registered','unknown') LIMIT 1""",(old['id'],))
                sent=bool(cur.fetchone())
            sent=sent or old.get('plan_id') is not None or old.get('task_type')=='execute'
            if sent:
                cur.execute("UPDATE ai_plans SET status='unknown',error_code='task_interrupted',message='消费者中断，请核对原请求和实际执行记录，不自动重放',completed_at=UTC_TIMESTAMP(3) WHERE (task_id=%s OR id=%s) AND status='generating'",(old['id'],old.get('plan_id')))
            cur.execute('''UPDATE ai_tasks SET status=%s,phase=%s,owner_token=NULL,lease_until=NULL,
                message=%s,error_code=%s,completed_at=IF(%s,UTC_TIMESTAMP(3),NULL) WHERE id=%s''',
                ('unknown' if sent else 'cancelled' if old['stop_requested'] else 'queued','unknown' if sent else 'cancelled' if old['stop_requested'] else 'queued',
                 '消费者中断，原请求可能已计费；保留原文且不自动重试' if sent else '准备阶段中断，尚未登记模型请求，重新排队',
                 'interrupted_request' if sent else None,sent or bool(old['stop_requested']),old['id']))
            if sent or old['stop_requested']:
                run_ledger.failed(cur,old,'每日消费者中断，原分析或执行可能已发生；仅核对历史，不自动重放')
        lane=" AND t.task_type='chat'" if personal is True else " AND t.task_type<>'chat'" if personal is False else ''
        priority="CASE WHEN t.task_type='execute' THEN 0 ELSE 1 END," if personal is False else ''
        cur.execute("""SELECT t.* FROM ai_tasks t WHERE t.status='queued'"""+lane+""" AND t.available_after<=UTC_TIMESTAMP(3)
            AND NOT EXISTS (SELECT 1 FROM ai_tasks prior WHERE (prior.scope_key=t.scope_key OR (prior.managed_id IS NOT NULL AND prior.managed_id=t.managed_id))
                AND prior.id<t.id AND prior.status IN ('queued','running')) ORDER BY """+priority+"t.id LIMIT 1 FOR UPDATE")
        row=cur.fetchone()
        if not row:return None
        owner=uuid.uuid4().hex
        cur.execute("""UPDATE ai_tasks SET status='running',phase='preparing',owner_token=%s,
            started_at=UTC_TIMESTAMP(3),lease_until=DATE_ADD(UTC_TIMESTAMP(3),INTERVAL 90 SECOND),heartbeat_at=UTC_TIMESTAMP(3),message='正在读取会话并准备资料' WHERE id=%s""",(owner,row['id']))
        return {**row,'status':'running','owner_token':owner}


def requeue(task):
    """每日/其他同ASIN工作占锁时短暂退避，避免假失败或重复模型请求。"""
    with database.transaction(True) as cur:
        fence(cur,task['id'],task['owner_token'])
        cur.execute("UPDATE ai_tasks SET status='queued',phase='queued',owner_token=NULL,lease_until=NULL,available_after=DATE_ADD(UTC_TIMESTAMP(3),INTERVAL 5 SECOND),message='同ASIN正在分析或执行，等待前一项结束' WHERE id=%s",(task['id'],))
