"""每日/人工方案统一查询视图；不复制历史表，不把聊天建议冒充平台已执行。"""
from services.ai import database
from datetime import datetime,timezone,timedelta
from core.validation import DomainError, positive_id
from services.ai.plans import plan_store, executions
from services.ai_operations import managed_store
from services.ai.conversations.protocol import native_prompt, native_task, object_value, LEGACY_MESSAGE

BJ=timezone(timedelta(hours=8))
INDEX_QUERY="""SELECT 'daily' source,id,started_at occurred_at FROM ai_operation_daily_runs WHERE managed_id=%s
    UNION ALL SELECT 'human' source,id,created_at occurred_at FROM ai_tasks
    WHERE managed_id=%s AND task_type='chat' AND EXISTS (SELECT 1 FROM ai_executions e WHERE e.plan_id=ai_tasks.plan_id)"""


def plan_header(cur,pid):
    """只取版本和方案摘要，不为列表加载本地完整报表快照。"""
    if not pid:return None
    cur.execute('SELECT id,status,prompt_json,result_json,report_date,completed_at FROM ai_plans WHERE id=%s',(pid,))
    return cur.fetchone()


def counts(cur,pid):
    """从唯一执行意图累计状态，人工多批确认不会重复计算方案或执行。"""
    if not pid:return 0,0
    cur.execute("SELECT COUNT(*) total,COALESCE(SUM(status='confirmed'),0) confirmed FROM ai_executions WHERE plan_id=%s",(pid,))
    row=cur.fetchone();return row['total'],int(row['confirmed'])


def record(cur,source,row):
    """将两种来源映射为同一列表结构；旧版仅元信息，不解释旧JSON方案。"""
    plan=plan_header(cur,row.get('plan_id'))
    current=native_prompt(plan['prompt_json']) if plan else native_task(cur,row) if source=='human' else False
    if source=='daily':
        item=managed_store.serialize_run(row)
        if not plan:
            cur.execute("SELECT * FROM ai_tasks WHERE run_id=%s AND task_type='daily'",(row['id'],));task=cur.fetchone()
            current=bool(task and native_task(cur,task))
    else:
        created=row['created_at'];local=created.replace(tzinfo=timezone.utc).astimezone(BJ)
        item={'id':str(row['id']),'managed_id':str(row['managed_id']),'plan_id':str(row['plan_id']) if row['plan_id'] else None,
              'run_date':local.date(),'report_date':row['report_date'],'started_at':created,'completed_at':row['completed_at'],
              'status':row['status'],'message':row['message'],'trigger_source':'human','actor_name':row['actor_name'],
              'actor_id':str(row['actor_id']),'summary':{},'audit_context':None}
    summary=object_value(plan.get('result_json')) if current and plan else {}
    summary=summary if isinstance(summary,dict) else {}
    actions=summary.get('actions',[]);actions=actions if isinstance(actions,list) else []
    changes=sum(isinstance(a,dict) and a.get('mode')=='change' for a in actions)
    executed,confirmed=counts(cur,row.get('plan_id')) if current else (0,0)
    if source=='daily':
        pending={a['action_id'] for a in actions if a.get('approval')=='confirm'}
        if row['status'] not in ('completed','partial'):
            pending.clear()
        if pending:
            from services.ai.plans.confirmations import decisions, TTL_HOURS
            pending.difference_update(decisions(cur,row['plan_id']))
            if not plan['completed_at'] or plan['completed_at']+timedelta(hours=TTL_HOURS)<=datetime.utcnow():
                pending.clear()
        item['summary']['pending_approval']=sorted(pending)
    item['summary']={**item['summary'],'conclusion':summary.get('summary','') if current else LEGACY_MESSAGE,
                     'change_count':changes,'executed_count':executed,'confirmed_count':confirmed}
    if source=='human':
        item['summary'].update(conclusion='人工确认的商品操作',change_count=executed)
        item['message']='仅展示实际操作记录'
    if source=='human' and row['status']=='completed':
        item['status']='completed' if confirmed==executed else 'partial'
    return {**item,'source':source,'history_key':source+':'+str(row['id']),'legacy':not current,'detail_available':current,
            'message':item['message'] if current else LEGACY_MESSAGE}


def listing(managed_id,params):
    """跨来源稳定分页；只包含每日优化和人工方案，不把普通讨论/确认批次重复列入。"""
    managed=managed_store.get_target(managed_id);page=positive_id(params.get('page',1),'页码')
    if page>100000:raise DomainError('页码过大')
    union=INDEX_QUERY
    with database.transaction() as cur:
        cur.execute('SELECT COUNT(*) n FROM ('+union+') h',(managed['id'],managed['id']));total=cur.fetchone()['n']
        cur.execute('SELECT * FROM ('+union+') h ORDER BY occurred_at DESC,source DESC,id DESC LIMIT 20 OFFSET %s',
                    (managed['id'],managed['id'],(page-1)*20));refs=list(cur.fetchall());items=[]
        for ref in refs:
            table='ai_operation_daily_runs' if ref['source']=='daily' else 'ai_tasks'
            cur.execute('SELECT * FROM '+table+' WHERE id=%s AND managed_id=%s',(ref['id'],managed['id']))
            row=cur.fetchone()
            if row:items.append(record(cur,ref['source'],row))
    return {'list':items,'total':total,'page':page}


def latest(cur,managed_id):
    """托管列表最近优化也使用统一来源，人工方案不再被最近每日记录覆盖。"""
    cur.execute('SELECT * FROM ('+INDEX_QUERY+') h ORDER BY occurred_at DESC,source DESC,id DESC LIMIT 1',(managed_id,managed_id));ref=cur.fetchone()
    if not ref:return None
    table='ai_operation_daily_runs' if ref['source']=='daily' else 'ai_tasks'
    cur.execute('SELECT * FROM '+table+' WHERE id=%s AND managed_id=%s',(ref['id'],managed_id));row=cur.fetchone()
    return record(cur,ref['source'],row) if row else None


def detail(source,record_id):
    """共用详情结构；先判版本再读取快照/执行，旧版直接返回占位且无写入入口。"""
    if source not in ('daily','human'):raise DomainError('优化记录来源无效',422)
    rid=positive_id(record_id,'优化记录')
    table='ai_operation_daily_runs' if source=='daily' else 'ai_tasks'
    with database.transaction() as cur:
        cur.execute('SELECT * FROM '+table+' WHERE id=%s',(rid,));raw=cur.fetchone()
        if not raw or source=='human' and (raw['task_type']!='chat' or raw['chat_mode']!='proposal' and not raw['plan_id']):raise DomainError('优化记录不存在',404)
        if source=='human' and not counts(cur,raw.get('plan_id'))[0]:raise DomainError('优化记录不存在',404)
        item=record(cur,source,raw)
    managed=managed_store.get_target(raw['managed_id'])
    base={'source':source,'run':item,'managed':managed,'legacy':item['legacy'],'message':item['message'],'plan':None,'executions':[],'context':{}}
    if item['legacy'] or not item.get('plan_id'):return base
    plan=plan_store.get(item['plan_id'],include_events=False)
    if plan.get('legacy'):return {**base,'legacy':True,'message':LEGACY_MESSAGE}
    from services.ai.conversations.scope import managed_identity
    from services.ai.conversations.conversation_store import scope, trace
    _,identity=managed_identity(raw['managed_id'])
    if scope(plan['dataset']['content']['identity'])[1]!=scope(identity)[1]:
        raise DomainError('历史账户范围已变化，不能用当前店铺配置查看或执行原建议',409)
    if source=='human':
        records=executions.history(plan['id'])['list']
        return {**base,'executions':records,'plan':{'id':plan['id'],'asin':plan['asin'],'status':'ready'}}
    # 旧托管请求曾包含人工问答，混合代次不经业务详情下发原始消息。
    with database.transaction() as cur:
        cur.execute("""SELECT id FROM ai_conversations WHERE id=%s AND state='active'
                    AND owner_user_id IS NULL AND scope_key=%s""",
                    (plan['ai_call']['prompt']['conversation']['id'],scope(identity)[1]))
        session=cur.fetchone()
    if session:
        plan['conversation_events']=trace(plan['id'],plan.get('task_id'))
    return {**base,'plan':plan,'executions':executions.history(plan['id'])['list'],'context':retained_context(plan)}


def retained_context(plan):
    """仅展示仍保留的会话执行与运行；原始附件不篡改，已清理旧记录不再列为待观察。"""
    context=plan['dataset']['content'].get('management_context',{})
    rows=context.get('observations',[])+context.get('pending_executions',[])
    ids=[row['execution_id'] for row in rows]
    previous=context.get('recent_runs',[])
    with database.transaction() as cur:
        if ids:
            cur.execute('SELECT id FROM ai_executions WHERE id IN ('+','.join(['%s']*len(ids))+')',ids)
            kept={str(row['id']) for row in cur.fetchall()}
        else:kept=set()
        if previous:
            cur.execute("SELECT id FROM ai_operation_daily_runs WHERE runtime_mode='conv_real' AND id IN ("+','.join(['%s']*len(previous))+')',[row['run_id'] for row in previous])
            runs={str(row['id']) for row in cur.fetchall()}
        else:runs=set()
    return {**context,'observations':[row for row in context.get('observations',[]) if str(row['execution_id']) in kept],
            'pending_executions':[row for row in context.get('pending_executions',[]) if str(row['execution_id']) in kept],
            'recent_runs':[row for row in previous if str(row['run_id']) in runs]}
