"""领取后的人工续聊编排；纯问答没有虚假方案，具体建议保存但绝不执行Amazon。"""
from services.ai import database
from services.ai.tasks.chat_tasks import fail
from . import runtime
from contextlib import ExitStack
from services.ai.providers import registry as models
from datetime import timedelta
from services.listing_performance.common import DomainError
from services.ai.tasks import chat_tasks as tasks, schedule
from services.ai.plans import plan_store, plans
from services.ai.conversations import conversation_store, conversation
from services.ai.plans import plan_contract
from services.ai.providers import contracts as plan_provider
from services.ai.memory import history as natural_history
from services.ai.core.codec import digest, dumps


def active(task,allow_stop=False):
    """收费/提交记忆前复核人工权限、商品范围、当前会话与租约；不依赖托管执行人。"""
    current,session,managed=tasks.checked_task(task['id'])
    if session['state']!='active' or str(managed['current_conversation_id'])!=str(session['id']):raise DomainError('对话已归档，未继续收费分析',409)
    if managed['shop_status']!=1:raise DomainError('店铺已停用，未继续分析',409)
    if not session.get('owner_user_id'):
        from services.ai.workspace import binding
        managed=binding.target(current,session,managed)
    with database.transaction(True) as cur:tasks.fence(cur,task['id'],task['owner_token'],allow_stop)
    return current,session,managed


def checkpoint(cur,task,session,memory,result,usage,plan_id=None):
    """任务终态和替换记忆同事务，人工问答不清除每日完整初始化标记。"""
    tasks.fence(cur,task['id'],task['owner_token'])
    if plan_id:
        # 个人方案在模型返回后才创建，随检查点关联已产生的请求。
        cur.execute("""UPDATE ai_model_requests SET plan_id=%s WHERE task_id=%s AND conversation_id=%s
                       AND scene='proposal' AND plan_id IS NULL""",(plan_id,task['id'],session['id']))
    cur.execute("SELECT MAX(id) id FROM ai_messages WHERE task_id=%s AND event_type='model_response'",(task['id'],))
    result={**result,'response_message_id':str(cur.fetchone()['id'])}
    cur.execute('SELECT revision,state FROM ai_conversations WHERE id=%s FOR UPDATE',(session['id'],))
    current=cur.fetchone()
    if not current or current['state']!='active' or current['revision']!=session['revision']:raise DomainError('会话记忆版本变化，保留原回答，不覆盖',409)
    if session.get('owner_user_id'):
        title=next((r['title'] for r in usage.get('rounds',[]) if r.get('title')),None)
        if title:
            cur.execute("UPDATE ai_conversations SET title=%s WHERE id=%s AND title_locked=0 AND revision=0",(title,session['id']))
        refs=session.get('selected_products')
        if refs:memory={**memory,'question':dumps({'products':refs,'question':memory['question']})}
    cur.execute('UPDATE ai_tasks SET stream_text=NULL WHERE id=%s',(task['id'],))
    natural_history.save(cur,session,'task:'+str(task['id']),memory['question'],memory['answer'],'human',task['actor_name'],task['id'],plan_id,task['created_at'])
    cur.execute('UPDATE ai_conversations SET revision=revision+1,updated_at=UTC_TIMESTAMP(3) WHERE id=%s',(session['id'],))
    # 有方案时输入档案移交原plans，保留相同input_hash和明确引用；纯回答继续保存在任务。
    cur.execute('''UPDATE ai_tasks SET status='completed',phase='completed',message=%s,
        result_json=%s,result_hash=%s,usage_json=%s,plan_id=%s,input_json=IF(%s IS NULL,input_json,NULL),
        completed_at=UTC_TIMESTAMP(3),lease_until=NULL WHERE id=%s''',
        ('AI已回复；建议待人工选择确认，尚未执行' if result['type']=='propose_plan' else 'AI已回复；本次没有修改平台',
         dumps(result),digest(result),dumps(usage),plan_id,plan_id,task['id']))


def process(task,invoke=None,stopping=None,*,expand_images=None):
    """按会话串行，单商品方案另取原 ASIN 双锁。这里只分析，不提交平台。"""
    invoke=invoke or models.analyze
    acquired=False;waiting_lock=False;plan_id=None;usage=None
    try:
        current,raw_session,managed=active(task)
        with ExitStack() as locks:
            if current['chat_mode']=='proposal':
                waiting_lock=True
                locks.enter_context(schedule.lock(managed))
                locks.enter_context(plans.lock(managed['shop_id'],managed['asin']))
                acquired=True;waiting_lock=False
            now=schedule.clock();today=now.astimezone(schedule.BJ).date()
            end=min(today-timedelta(days=1),now.astimezone(schedule.SOURCE_ZONE).date()-timedelta(days=1))
            clock={'report_end':str(end),'run_date':today,'now':now}
            session=raw_session
            pack,data,prepared,dispatch=runtime.prepare(task,session,managed,clock)
            session['selected_products']=prepared['scope']['products']
            if invoke is models.analyze:invoke=runtime.streaming_invoke(task,prepared,invoke,expand_images)
            frozen=[pack,data,prepared]
            with database.transaction(True) as cur:
                tasks.fence(cur,task['id'],task['owner_token'])
                cur.execute('UPDATE ai_tasks SET report_date=%s,input_json=%s,input_hash=%s WHERE id=%s',
                            (end,dumps(frozen),digest(frozen),task['id']))
            def permitted():
                """每轮调用前重查权限/租约，并响应进程退出请求，不撤销已发生计费。"""
                active(task)
                if stopping and stopping():raise DomainError('消费者正在停止，不再发起下一轮AI请求',409)
            result,usage,memory=conversation.run(data,prepared,session,None,invoke,permitted,dispatch=dispatch)
            active(task)
            if result['type']=='propose_plan':
                with database.transaction(True) as cur:
                    tasks.fence(cur,task['id'],task['owner_token'])
                    cur.execute('UPDATE ai_tasks SET input_json=%s,input_hash=%s WHERE id=%s',
                                (dumps(frozen),digest(frozen),task['id']))
                token=digest(['human-plan',task['id']])[:32]
                plan_id=plan_store.insert(pack,data,prepared,digest(['human-plan',task['id'],digest(frozen)]),token,
                    task['actor_id'],prepared['request']['model'],plan_contract.VERSION,task_id=task['id'])
                saved_plan={**result['plan'],'execution_available':False,'runtime_mode':'real','execution_policy':'confirm_required'}
                plan_store.finish(plan_id,'ready',saved_plan,usage,message='人工对话建议已保存，待用户选择确认；本次分析不自动执行',
                    on_ready=lambda cur:checkpoint(cur,task,session,memory,result,usage,plan_id))
            else:
                with database.transaction(True) as cur:checkpoint(cur,task,session,memory,result,usage)
    except DomainError as error:
        if waiting_lock and not acquired and error.status==409:
            try:tasks.requeue(task)
            except DomainError:fail(task,'stopped',str(error),usage)
            return
        fail(task,'stopped',str(error),usage)
    except plan_provider.Failure as error:fail(task,error.code,str(error),error.usage)
    except Exception as error:
        from services.ai.plans.execution_diagnostics import capture
        diagnostic=capture(error,'human_chat_analysis','chat-task:'+str(task['id']))
        fail(task,'unknown','人工分析出现内部异常（'+diagnostic['exception_type']+'）；原请求和回答保留，不自动重试，尚未执行平台修改',
            {**(usage or {}),'diagnostic':diagnostic})
    finally:
        if plan_id:
            with database.transaction(True) as cur:
                cur.execute("UPDATE ai_plans SET status='failed',error_code='chat_finalize_failed',message='人工建议归档未完成，未执行',completed_at=UTC_TIMESTAMP(3) WHERE id=%s AND status='generating'",(plan_id,))
