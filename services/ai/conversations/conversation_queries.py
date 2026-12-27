"""按归属读取会话消息和原始记录；不调用模型或Amazon，不篡改旧会话原文。"""
from services.ai import database
from datetime import timezone
from services.listing_performance.common import DomainError, positive_id
from services.ai.conversations import conversation_store as store
from services.ai.tasks import chat_tasks
from services.ai.conversations.protocol import native_prompt, native_task, object_value, LEGACY_MESSAGE

STATUS = {'not_sent':'未发送','confirmed':'属性已回读确认','rejected':'被拒绝','unknown':'结果待核实',
          'submitted':'已提交待回读','pending':'等待平台处理','preparing':'准备中','submitting':'提交中','issues':'平台处理有问题',
          'conflict':'前值/依赖或人工策略冲突·未发送','superseded':'已被后续操作替代'}


def managed_identity(managed_id):
    """只取当前账户范围，无凭据密钥；后续会话编号必须再核对此边界。"""
    with database.transaction() as cur:
        cur.execute('''SELECT m.*,s.credential_group_id,s.region,s.ads_profile_id,s.shop_name,s.status shop_status,s.marketplace_id account_marketplace
            FROM ai_operation_managed_asins m JOIN amazon_shops s ON s.id=m.shop_id WHERE m.id=%s''',
            (positive_id(managed_id,'托管编号'),))
        managed=cur.fetchone()
    if not managed:raise DomainError('托管ASIN不存在',404)
    if managed['account_marketplace']!=managed['marketplace_id']:raise DomainError('店铺站点已变化，请先核对托管范围',409)
    identity={key:managed[key] for key in ('credential_group_id','region','marketplace_id','ads_profile_id','asin')}
    identity['id']=managed['shop_id']
    return managed,identity


def public_session(row):
    """只返回会话目录元信息，不将账户JSON或完整记忆夹在每页响应内。"""
    fields=('id','generation','state','title','revision','created_at','updated_at','archived_at',
            'daily_baseline_pending','baseline_plan_id')
    return {**{key:str(row[key]) if key in ('id','baseline_plan_id') and row[key] is not None else
            bool(row[key]) if key=='daily_baseline_pending' else row[key] for key in fields},'last_message_at':row.get('last_message_at')}


def require_session(session_id):
    """会话按账户范围核验，不要求存在托管配置。"""
    from services.ai.workspace import products
    with database.transaction() as cur:
        cur.execute('SELECT * FROM ai_conversations WHERE id=%s',(positive_id(session_id,'会话'),));session=cur.fetchone()
    if not session:raise DomainError('会话不存在',404)
    if session.get('owner_user_id'):
        return session,{'id':None,'current_conversation_id':session['id']}
    target=products.resolve(session['shop_id'],session['asin'])
    if session['scope_key']!=target['scope_key']:raise DomainError('会话账户配置已变化，不允许跨账户读取',409)
    return session,target


def describe(row,plan,task=None):
    """只解释原生事件；旧版返回占位，不兼容旧request_data/final_plan或附件。"""
    from services.ai.conversations.protocol import LEGACY_MESSAGE
    result={'id':str(row['id']),'plan_id':str(row['plan_id']) if row['plan_id'] is not None else None,
            'task_id':str(row['task_id']) if row.get('task_id') is not None else None,
            'event_type':row['event_type'],'role':'erp','round':row['round_no'],
            'created_at':row['created_at'].replace(tzinfo=timezone.utc).isoformat(),'title':'ERP',
            'text':'','has_original':True,'attachment_name':'原始请求与结果.json','actor':plan.get('actor_name')}
    if not row.get('_native'):
        return {**result,'event_type':'legacy','legacy':True,'title':'旧版本记录','text':LEGACY_MESSAGE,'has_original':False}
    payload=store.checked(row,'payload_json','payload_hash');kind=row['event_type']
    result['engine']='native-tools-v1'
    # 历史导入只保留本人的自然问答，不提供旧共享会话的工具过程或请求原文。
    if payload.get('history_turn_id') and row.get('task_id') is None and row.get('plan_id') is None:
        result.update(imported=True,has_original=False)
    if kind=='user_message':
        result.update(products=payload.get('products',[]),shop=payload.get('shop'),images=payload.get('images',[]),role='user',title=payload.get('actor_name','运营人员'),text=payload.get('text',''),actor=None)
    elif kind=='model_request':
        result.update(title='ERP · 自然任务',text=payload.get('question',''),
                      technical=bool(task and task['task_type']=='chat') or row['round_no']>1,memory=payload.get('memory'))
    elif kind=='data_response':
        result.update(title='ERP · 工具查询',technical=True,text='工具查询结果已保存')
    elif kind=='model_response':
        answer=payload.get('response') or {};answer=answer if isinstance(answer,dict) else {}
        kind_reply=answer.get('type');is_process=kind_reply in ('tool_calls','tool_progress')
        stats=object_value((task or {}).get('usage_json'))
        model=stats.get('model') if isinstance(stats,dict) else None
        result.update(role='assistant',title='AI · 工具分析过程' if is_process else (model or 'AI'),
                      technical=is_process,response_type=kind_reply,
                      has_error=bool(payload.get('error_code')),text=answer.get('reply') or payload.get('message') or '本轮没有自然回复')
        if payload.get('error_code'):result['error_note']=payload.get('message','本次分析未完成，不自动重发')
        usage=payload.get('usage') or {}
        result['usage']={k:usage.get(k) for k in ('prompt_tokens','completion_tokens','prompt_cache_hit_tokens','prompt_cache_miss_tokens')}
    elif kind=='human_decision':
        actor=payload.get('actor') or {}
        result.update(role='user',title=actor.get('name','运营人员'),actor=None,
                      text=('已确认执行' if payload.get('decision')=='execute' else '已拒绝')+'行动：'+', '.join(payload.get('action_ids',[])))
    elif kind in ('execution_feedback','execution_recovery','confirmation_feedback'):
        lines=[payload.get('message',''),payload.get('note','')]
        lines.extend(str(r.get('label',r.get('execution_id','')))+'：'+STATUS.get(r.get('status'),r.get('status','待核实')) for r in payload.get('executions',[]))
        result.update(title='ERP · 真实执行结果',text='\n'.join(x for x in lines if x),technical=True)
    else:result.update(text='当前事件原文已保存',technical=True)
    return result



# 消息列表走轻量字段。协议可从提问事件或方案判断，无需逐轮读入完整经营档案。
TASK_FIELDS="""id,conversation_id,user_message_id,actor_id,actor_name,status,phase,message,error_code,
    stop_requested,report_date,plan_id,created_at,started_at,completed_at,task_type,chat_mode,
    run_id,confirmation_id,stream_rev,stream_text,result_json,result_hash,usage_json"""


def messages(session_id,params):
    """按稳定事件ID游标分页，列表只传阅读版，完整messages及附件点击时单独读取。"""
    session,managed=require_session(session_id)
    before=positive_id(params['before_id'],'消息游标') if params.get('before_id') else None
    after=positive_id(params['after_id'],'消息游标') if params.get('after_id') else None
    if before and after:raise DomainError('不能同时使用向前和向后消息游标')
    with database.transaction() as cur:
        # 只在旧事件没有阅读版时才取审计正文。校验使用对应版本的摘要值。
        cur.execute("""SELECT m.id,m.conversation_id,m.task_id,m.plan_id,m.round_no,m.event_type,m.created_at,
                       IF(p.message_id IS NULL,m.payload_json,p.preview_json) payload_json,
                       COALESCE(p.preview_hash,m.payload_hash) payload_hash,
                       EXISTS(SELECT 1 FROM ai_messages a WHERE a.event_type='model_response'
                           AND a.conversation_id=m.conversation_id AND a.round_no=m.round_no
                           AND IF(m.task_id IS NULL,a.plan_id=m.plan_id,a.task_id=m.task_id)) delivered
                       FROM ai_messages m LEFT JOIN ai_message_previews p
                       ON p.message_id=m.id AND p.source_hash=m.payload_hash WHERE m.conversation_id=%s"""
                    +(' AND m.id<%s' if before else ' AND m.id>%s' if after else '')+
                    (' ORDER BY m.id ASC LIMIT 21' if after else ' ORDER BY m.id DESC LIMIT 21'),
                    (session['id'],before or after) if before or after else (session['id'],))
        rows=list(cur.fetchall());more=len(rows)>20;rows=rows[:20]
        if not after:rows.reverse()
        plans_by_id={}
        for pid in {r['plan_id'] for r in rows if r['plan_id'] is not None}:
            cur.execute('''SELECT JSON_UNQUOTE(JSON_EXTRACT(IF(JSON_VALID(p.prompt_json),p.prompt_json,'{}'),'$.conversation.protocol')) protocol,COALESCE(NULLIF(u.nickname,''),u.username) actor_name
                FROM ai_plans p LEFT JOIN users u ON u.id=p.actor_id WHERE p.id=%s''',(pid,))
            p=cur.fetchone()
            plans_by_id[pid]={'native':bool(p and p['protocol']=='native-tools-v1'),'actor_name':p['actor_name'] if p else None}
        items=[]
        from services.ai.tasks import chat_tasks
        tasks_by_id={}
        ids=list({r['task_id'] for r in rows if r.get('task_id') is not None})
        if ids:
            cur.execute('SELECT '+TASK_FIELDS+' FROM ai_tasks WHERE id IN %s AND conversation_id=%s',(ids,session['id']))
            for task in list(cur.fetchall()):
                task['_native']=native_task(cur,task)
                tasks_by_id[task['id']]=task
        summaries={tid:chat_tasks.public(task,task['_native']) for tid,task in tasks_by_id.items()}
        compact=params.get('compact')=='1'
        for row in rows:
            task=tasks_by_id.get(row.get('task_id'))
            payload=object_value(row['payload_json'])
            row['_native']=bool(isinstance(payload,dict) and payload.get('engine')=='native-tools-v1' or
                                plans_by_id.get(row['plan_id'],{}).get('native') or task and task.get('_native'))
            item=describe(row,plans_by_id.get(row['plan_id'],{'actor_name':task['actor_name'] if task else None,'actions':[]}),task)
            if task and not compact:item['task']=summaries[task['id']]
            item['documents']=[]
            if row['_native'] and row['event_type']=='model_request':
                payload=store.checked(row,'payload_json','payload_hash')
                item['interaction']=payload.get('interaction')
                item['delivery_note']='已有对应调用结果事件（不代表AI读完每个文件）' if row['delivered'] else '请求已登记；是否收到/计费请核对结果，勿重复运行'
            items.append(item)
        cur.execute("SELECT "+TASK_FIELDS+" FROM ai_tasks WHERE scope_key=%s AND status IN ('queued','running') ORDER BY id LIMIT 20",(session['scope_key'],))
        pending=[chat_tasks.public(r,native_task(cur,r)) for r in list(cur.fetchall())]
    return {'session':public_session(session),'managed_id':str(managed['id']) if managed['id'] else None,'pending_tasks':pending,
            'list':items,'has_more':more,**({'tasks':{str(k):v for k,v in summaries.items()}} if compact else {}),
            'next_before_id':str(rows[0]['id']) if rows else None,'last_id':str(rows[-1]['id']) if rows else None}


def original(session_id,message_id):
    """只读查看所属会话原文和资料，使用固定主键而非文件路径，校验原hash。"""
    session,managed=require_session(session_id)
    with database.transaction() as cur:
        cur.execute('SELECT * FROM ai_messages WHERE id=%s AND conversation_id=%s',
                    (positive_id(message_id,'消息编号'),session['id']))
        row=cur.fetchone()
    if not row:raise DomainError('该会话中没有此消息',404)
    payload=object_value(row['payload_json']);current=isinstance(payload,dict) and payload.get('engine')=='native-tools-v1'
    with database.transaction() as cur:
        if not current and row.get('plan_id'):
            cur.execute('SELECT prompt_json FROM ai_plans WHERE id=%s',(row['plan_id'],));p=cur.fetchone();current=bool(p and native_prompt(p['prompt_json']))
        if not current and row.get('task_id'):
            cur.execute('SELECT * FROM ai_tasks WHERE id=%s',(row['task_id'],));task=cur.fetchone();current=bool(task and native_task(cur,task))
    if not current:return {'id':str(row['id']),'legacy':True,'message':LEGACY_MESSAGE,'documents':[]}
    return {'id':str(row['id']),'hash':row['payload_hash'],'event_type':row['event_type'],
            'payload':store.checked(row,'payload_json','payload_hash'),'documents':[]}
