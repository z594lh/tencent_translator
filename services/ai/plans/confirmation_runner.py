"""人工确认执行编排：不调用模型，不造每日账本，复用正式前值预检/写入/回读。"""
from services.ai import database
from services.incident_center.business import ai_failure
import json
from core.validation import DomainError
from services.permissions.identity import ai_operation
from services.ai.plans import confirmations, plans, executions
from services.ai.conversations import conversation_store
from services.ai.tasks import chat_tasks, schedule
from services.ai.workspace.binding import execution_identity
from services.ai.workspace import access
from services.ai.approvals import rules
from services.ai.core.codec import dumps, digest


def consume(task,*,stopping):
    """明确确认的人工操作始终复核本人执行权限和商品范围。"""
    frozen=conversation_store.checked(task,'input_json','input_hash')
    daily=frozen.get('daily_review',False)
    def permitted():
        current,personal,target=chat_tasks.checked_task(task['id'])
        if frozen.get('approval_version') and not rules.can_approve(access.authorize(current['actor_id'],'ai_approvals:approve'),daily):
            raise DomainError('审批权限已变更，已停止执行',403)
        if daily:
            access.for_actor(current['actor_id']).require(target['shop_id'])
            access.authorize(current['actor_id'],'ai_operations:manage')
            access.authorize(current['actor_id'],'ai_chat:execute')
            if (not personal or personal.get('owner_user_id') or not target['enabled']
                    or target['id']!=current['managed_id'] or target['current_conversation_id']!=personal['id']):
                raise DomainError('原托管已暂停或会话已变化',409)
        elif not personal or personal.get('owner_user_id')!=current['actor_id']:
            raise DomainError('人工执行必须来自本人对话',403)
        else:
            access.product(task['actor_id'],target,'ai_chat:execute')
        chat_tasks.require_running(task,stopping)
        return target
    permitted()
    return process(task,permitted)


def process(task,permitted):
    """在同ASIN双锁内执行已确认子集；依赖未确认则不提交后项，部分失败逐项保留。"""
    daily=conversation_store.checked(task,'input_json','input_hash').get('daily_review',False)
    plan,origin,session,managed=confirmations.source(task['plan_id'],daily)
    if task['conversation_id']!=session['id']:
        raise DomainError('确认任务与原会话不符',409)
    with schedule.lock(managed),plans.lock(managed['shop_id'],managed['asin']):
        frozen=conversation_store.checked(task,'input_json','input_hash')
        with database.transaction() as cur:
            cur.execute('SELECT * FROM ai_confirmations WHERE id=%s AND task_id=%s',(task['confirmation_id'],task['id']))
            batch=cur.fetchone()
        if not batch or batch['decision']!='execute':raise DomainError('缺少原人工确认批次',409)
        ids=json.loads(batch['action_ids_json']);actions=[a for a in plan['result']['actions'] if a['action_id'] in ids]
        if len(actions)!=len(ids):raise DomainError('确认行动与原方案不符',409)
        def active():
            """每次提交前重查权限、启停、原会话、期限、执行身份和较新同对象结论。"""
            latest=permitted()
            with database.transaction() as cur:executor=confirmations.executor(cur,latest)
            if str(executor['id'])!=frozen['executor_user_id']:raise DomainError('AI执行人已变化，请重新分析并确认',409)
            # 暂停后允许人工接管 SKU，仍必须核对本人权限和确认时冻结的 AI 执行账号。
            if latest['id'] and latest['enabled']:execution_identity(latest)
            snapshot=confirmations.view(plan['id'],task['actor_id'],daily)
            rows={a['action_id']:a for a in snapshot['actions']}
            if any(rows[aid]['invalid_reason'] for aid in ids):raise DomainError('原建议已失效，未继续提交，请重新分析',409)
        active()
        chat_tasks.phase(task['id'],task['owner_token'],'executing','正在执行已确认行动，不调用AI；每项先核对实时前值')
        try:
            for action in executions.order_actions(actions):
                active()
                operation={'listing_text_update':'text','listing_price_update':'price'}.get(action['kind'],'update')
                with ai_operation(frozen['executor_user_id'],task['actor_id'],None,action['action_id'],operation,
                    task_id=task['id'],plan_id=plan['id'],confirmation_id=task['confirmation_id'],
                    conversation_id=task['conversation_id'],proposed_by=frozen['proposed_by']):
                    # 若同批标题未真实确认，亮点不根据“受理”推断依赖已经生效。
                    titles=[a for a in actions if a['kind']=='listing_text_update' and a['subject']['field']=='item_name'
                        and a['subject'].get('sku')==action['subject'].get('sku')]
                    records={r['action_id']:r for r in executions.history(plan['id'])['list']}
                    if action['kind']=='listing_text_update' and action['subject']['field']=='title_differentiation' and any(records.get(a['action_id'],{}).get('status')!='confirmed' for a in titles):
                        executions.hold(plan,action,frozen['executor_user_id'],'同批标题尚未回读确认或执行失败，本亮点未发送')
                        continue
                    result=executions.execute(plan['id'],{'action_ids':[action['action_id']]},frozen['executor_user_id'],active)['list'][0]
                    if result['status'] in ('submitting','submitted','pending','unknown'):executions.verify(result['id'])
        finally:
            records=executions.history(plan['id'])['list']
            selected=[r for r in records if r['action_id'] in ids]
            feedback(plan,task,batch,selected)
        with database.transaction(True) as cur:
            chat_tasks.fence(cur,task['id'],task['owner_token'],allow_stop=True)
            result={'type':'execution_result','confirmation_id':str(batch['id']),
                    'executions':[{'id':r['id'],'action_id':r['action_id'],'status':r['status']} for r in selected]}
            note='已确认行动处理完毕；'+('全部回读一致' if len(selected)==len(ids) and all(r['status']=='confirmed' for r in selected) else '部分行动未发送或待核对，以逐项执行记录为准')
            cur.execute('''UPDATE ai_tasks SET status='completed',phase='completed',message=%s,
                result_json=%s,result_hash=%s,completed_at=UTC_TIMESTAMP(3),lease_until=NULL WHERE id=%s''',
                (note,dumps(result),digest(result),task['id']))
        if len(selected)!=len(ids) or any(r['status']!='confirmed' for r in selected):
            ai_failure(task,'confirmation_incomplete')


def feedback(plan,task,batch,records):
    """每批次追加执行事实，保留未确认项，不覆盖AI原回复或替换工作记忆。"""
    payload={'confirmation_id':str(batch['id']),'task_id':str(task['id']),'plan_id':plan['id'],
        'message':'人工确认批次执行结果；未选择行动没有执行，不因用户确认就认定平台成功',
        'confirmed_by':json.loads(batch['actor_json']),
        'executions':[{'execution_id':r['id'],'action_id':r['action_id'],'label':r['action']['label'],
            'ref':r['action']['ref'],'before':r['action']['before'],'after':r['action']['after'],
            'status':r['status'],'verified_at':r['verified_at']} for r in records]}
    conversation_store.append(task['conversation_id'],plan['id'],int(batch['id']),'confirmation_feedback',payload)
