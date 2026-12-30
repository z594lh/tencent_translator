"""每日托管入队和消费。定时入口只登记，跨日消费不漂移任务日。"""
from services.ai import database
from datetime import timedelta, timezone
from services.permissions import operators as operator_accounts
from core.validation import DomainError, positive_id
from services.ai.tasks import chat_tasks
from services.incident_center.business import ai_failure
from services.ai.tasks.schedule import clock, BJ, SOURCE_ZONE
from services.ai.conversations import conversation_queries, conversation_store
from services.ai_operations import daily_runner, managed_store
from services.ai.core.codec import digest, dumps


def consume(task,*,stopping):
    """托管负责复核自己的授权人，人工确认不进入该分支。"""
    def permitted():
        daily_runner.authorize_actor(task['actor_id'])
        chat_tasks.require_running(task,stopping)
    permitted()
    run=managed_store.get_run(task['run_id'])
    result=daily_runner.run_one(task['managed_id'],task['actor_id'],run['trigger_source'],
        now=task['scheduled_at'].replace(tzinfo=timezone.utc),authorize=permitted,task=task)
    with database.transaction(True) as cur:
        chat_tasks.fence(cur,task['id'],task['owner_token'],allow_stop=True)
        status='completed' if result['status'] in ('completed','partial') else 'failed'
        cur.execute('''UPDATE ai_tasks SET status=%s,phase=%s,message=%s,plan_id=%s,
            completed_at=UTC_TIMESTAMP(3),lease_until=NULL WHERE id=%s''',
            (status,status,result['message'],result['plan_id'],task['id']))
    if result['status'] in ('failed','partial','unknown'):
        ai_failure(task,result['status'])


def enqueue(managed_id,actor=None,source='manual',now=None):
    """与每日账本同事务登记唯一作业；cron允许离线排队，人工入口明确要求在线。"""
    if source not in ('manual','scheduled'):raise DomainError('每日触发来源无效')
    now=now or clock()
    if now.tzinfo is None:raise DomainError('任务时钟必须包含时区')
    managed,identity=conversation_queries.managed_identity(managed_id)
    actor=positive_id(actor if actor is not None else managed['actor_id'],'人工授权人')
    from services.permissions.shop_scope import for_actor
    for_actor(actor).require(managed['shop_id'])
    for_actor(managed['actor_id']).require(managed['shop_id'])
    daily_runner.authorize_actor(actor)
    today=now.astimezone(BJ).date()
    end=min(today-timedelta(days=1),now.astimezone(SOURCE_ZONE).date()-timedelta(days=1))
    with database.transaction(True) as cur:
        current=managed_store.target(cur,managed['id'],True)
        cur.execute("SELECT * FROM ai_operation_daily_runs WHERE managed_id=%s AND run_date=%s AND runtime_mode='conv_real'",(managed['id'],today))
        old=cur.fetchone()
        if old:
            cur.execute("SELECT * FROM ai_tasks WHERE run_id=%s",(old['id'],));task=cur.fetchone()
            return {'run':managed_store.serialize_run(old),'task':chat_tasks.public(task) if task else None,'reused':True}
        if not current['enabled'] or managed['shop_status']!=1:raise DomainError('托管或店铺已停用，不登记每日任务',409)
        if source=='manual' and not chat_tasks.health()['online']:raise DomainError('AI消费者离线，请先启动服务；本次未创建任务',503)
        ai=operator_accounts.read_ai(cur,current['executor_user_id']);initiator=operator_accounts.get_user(cur,actor)
        if initiator['account_type']!='human':raise DomainError('每日任务需要人工授权人',403)
        audit={'source':'AI','executor':operator_accounts.snapshot(ai),'initiated_by':operator_accounts.snapshot(initiator)}
        cur.execute('''INSERT INTO ai_operation_daily_runs
            (managed_id,run_date,report_date,runtime_mode,trigger_source,status,actor_id,executor_user_id,audit_context_json,summary_json,message,started_at,updated_at)
            VALUES (%s,%s,%s,'conv_real',%s,'queued',%s,%s,%s,'{}','已入统一队列；实际分析和执行结果请查看后续历史',UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))''',
            (managed['id'],today,end,source,actor,ai['id'],dumps(audit)))
        rid=cur.lastrowid
        cur.execute('''INSERT INTO ai_tasks
            (managed_id,conversation_id,scope_key,request_token,actor_id,actor_name,task_type,run_id,scheduled_at,report_date,message,created_at,available_after)
            VALUES (%s,NULL,%s,%s,%s,%s,'daily',%s,%s,%s,'每日任务已排队，等待同ASIN前序任务结束',UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))''',
            (managed['id'],conversation_store.scope(identity)[1],digest(['daily',managed['id'],str(today)])[:32],actor,
             (initiator.get('nickname') or initiator['username'])[:100],rid,now.astimezone(timezone.utc).replace(tzinfo=None),end))
        tid=cur.lastrowid
        marker={'engine':'native-tools-v1'}
        cur.execute('UPDATE ai_tasks SET input_json=%s,input_hash=%s WHERE id=%s',(dumps(marker),digest(marker),tid))
        cur.execute('SELECT * FROM ai_tasks WHERE id=%s',(tid,));task=cur.fetchone()
        cur.execute('SELECT * FROM ai_operation_daily_runs WHERE id=%s',(rid,))
        return {'run':managed_store.serialize_run(cur.fetchone()),'task':chat_tasks.public(task,True),'reused':False}


def run_due(now=None):
    """18:30后仅幂等入队；同ASIN忙/消费者离线仍保留任务，不在cron同步收费执行。"""
    now=now or clock();local=now.astimezone(BJ)
    if (local.hour,local.minute)<(18,30):
        return {'status':'not_due','message':'尚未到北京时间18:30，未运行','runtime_mode':'real','processed':0,'failed':0}
    results=[]
    for managed_id in managed_store.enabled_targets():
        try:
            row=enqueue(managed_id,source='scheduled',now=now)
            results.append({'id':row['run']['id'],'task_id':row['task']['id'] if row['task'] else None,
                            'status':row['run']['status'],'reused':row['reused']})
        except DomainError as error:
            ai_failure({'task_type':'daily','managed_id':managed_id},'enqueue_failed',error=error)
            results.append({'managed_id':str(managed_id),'status':'enqueue_failed','message':str(error),'reused':False})
    return {'status':'enqueued','message':'仅登记每日队列，不代表分析执行已完成','runtime_mode':'real','processed':len(results),
            'failed':sum(r['status']=='enqueue_failed' for r in results),'runs':results}
