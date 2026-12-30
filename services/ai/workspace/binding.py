"""共享商品执行人和托管指导身份校验。"""
from services.ai import database
from services.permissions import operators as operator_accounts
from services.permissions.shop_scope import resolve
from core.validation import DomainError
from services.listing_performance.common import identity
from core.time import utc_now
from services.listing_performance import ownership_repository
from services.ai.conversations import conversation_store
from services.ai.workspace import access


def execution_identity(managed):
    """只读核对AI绑定及全部子SKU当前/预约归属；人工交接后不擅自夺回负责人。"""
    if not managed.get('executor_user_id'):
        raise DomainError('旧托管尚未绑定AI，请点击同步AI归属后运行',409)
    with database.transaction() as cur:
        resolve(cur,managed['actor_id']).require(managed['shop_id'])
        ai=operator_accounts.read_ai(cur,managed['executor_user_id'])
        cur.execute('''SELECT sku FROM amazon_listings WHERE shop_id=%s AND marketplace_id=%s AND BINARY asin=BINARY %s
            AND is_deleted=0 AND COALESCE(LOWER(parentage_level),'')<>'parent' LIMIT 201''',
            (managed['shop_id'],managed['marketplace_id'],managed['asin']))
        rows=cur.fetchall();now=utc_now()
        if not 1<=len(rows)<=200:raise DomainError('托管商品子SKU缺失或超过200个，请核对配置',409)
        for row in rows:
            scope=ownership_repository.scope(cur,{'identity_key':identity(int(managed['shop_id']),managed['marketplace_id'],row['sku'])})
            histories=ownership_repository.histories(cur,scope['id']) if scope else []
            current=ownership_repository.active_at(histories,now)
            future=[h for h in histories if h['effective_from_utc']>now]
            selected=future[0] if len(future)==1 else current if not future else None
            if not selected or selected['owner_user_id']!=ai['id']:
                raise DomainError(f"SKU {row['sku']} 未归属或未预约给AI；请暂停检查人工交接，确认后同步AI归属",409)
        return operator_accounts.snapshot(ai)


def owner(cur, managed):
    if not managed.get('executor_user_id'):
        raise DomainError('尚未绑定 AI 运营账号，请先检查托管配置',409)
    return operator_accounts.snapshot(operator_accounts.read_ai(cur,managed['executor_user_id']))


def summary_session(job,session,target):
    if job['requested_by'] or not target.get('enabled') or target['current_conversation_id']!=session['id']:
        raise DomainError('托管状态已变化',409)
    with database.transaction() as cur:
        cur.execute('SELECT actor_id,executor_user_id FROM ai_operation_managed_asins WHERE id=%s AND enabled=1 AND current_conversation_id=%s',
                    (target['id'],session['id']))
        assignment=cur.fetchone()
        if assignment:owner(cur,assignment)
    if not assignment:raise DomainError('托管授权已变化',409)
    access.for_actor(assignment['actor_id']).require(session['shop_id'])
    access.authorize(assignment['actor_id'],'ai_operations:manage')
    return session


def target(task,session,managed):
    """每轮收费及写入记忆前复核账号、发言权限和商品，不接受旧的共享聊天作业。"""
    access.for_actor(task['actor_id']).require(managed['shop_id'])
    access.authorize(task['actor_id'],'ai_operations:manage')
    if (task['chat_mode']!='discussion' or task['product_scope']!=task['scope_key']
            or not managed['enabled'] or managed['id']!=task['managed_id']):
        raise DomainError('指导任务与当前托管商品不一致',409)
    with database.transaction() as cur:
        operator=owner(cur,managed)
        cur.execute("""SELECT payload_json,payload_hash FROM ai_messages
            WHERE id=%s AND task_id=%s AND conversation_id=%s AND event_type='user_message'""",
            (task['user_message_id'],task['id'],session['id']))
        payload=conversation_store.checked(cur.fetchone(),'payload_json','payload_hash')
    if (payload.get('source')!='operator_guidance' or payload.get('operator_id')!=operator['id']
            or payload.get('actor_id')!=task['actor_id']):
        raise DomainError('指导人或 AI 运营账号已变化',409)
    return {**managed,'targets':[managed],'question_payload':payload}
