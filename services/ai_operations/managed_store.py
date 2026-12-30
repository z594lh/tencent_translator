"""ASIN托管绑定AI人员、负责区间与每日账本，不修改Amazon商品或广告。

开启/恢复交接遵循固定北京时间15:00：2026-10-26 14:00→27日，15:00→28日。
暂停仅停止任务，负责人不自动退回；需要人工在分配页明确交接。
"""
from services.permissions.shop_scope import current as shop_scope, resolve
from services.ai import database
from services.ai.tasks import chat_tasks
from datetime import timezone
from zoneinfo import ZoneInfo
from core.validation import DomainError, positive_id
from core.time import utc_now
from services.listing_performance.common import identity
from services.listing_performance import ownership_service, ownership_repository
from services.permissions import operators as operator_accounts
from services.ai.commerce import repository
from services.ai.core.codec import dumps


def target(cur, managed_id, lock=False):
    """按托管编号查询配置，写入流程可加行锁。"""
    cur.execute('SELECT * FROM ai_operation_managed_asins WHERE id=%s'+(' FOR UPDATE' if lock else ''), (managed_id,))
    row = cur.fetchone()
    if not row:raise DomainError('托管ASIN不存在', 404)
    shop_scope().require(row["shop_id"])
    return row


def serialize_target(row):
    """转换托管配置的编号与启停状态，供接口返回。"""
    return {k: str(v) if v is not None and k in ('id','shop_id','actor_id','executor_user_id') else bool(v) if k == 'enabled' else v for k,v in row.items()}


def serialize_run(row):
    """解析每日账本摘要并保留任务日期与关联计划。"""
    result = {k: str(v) if v is not None and k in ('id','managed_id','plan_id','actor_id','executor_user_id') else v
              for k,v in row.items() if k not in ('summary_json','audit_context_json')}
    from services.ai.conversations.protocol import object_value
    summary=object_value(row.get('summary_json'));audit=object_value(row.get('audit_context_json'))
    result['summary'] = summary if isinstance(summary,dict) else {}
    result['audit_context'] = audit if isinstance(audit,dict) and isinstance(audit.get('executor'),dict) and isinstance(audit.get('initiated_by'),dict) else None
    return result


def get_target(managed_id):
    """只读获取指定ASIN托管配置。"""
    with database.transaction() as cur:return serialize_target(target(cur, positive_id(managed_id,'托管编号')))


def add(body, actor):
    """核对本店子ASIN并绑定AI，配置及负责历史同事务；重复添加不自动恢复暂停。"""
    if not isinstance(body,dict) or set(body) != {'shop_id','asin'}:raise DomainError('请选择本店ASIN')
    import re
    shop = positive_id(body['shop_id'],'店铺');asin = str(body['asin']).strip().upper()
    if not re.fullmatch('[A-Z0-9]{10}',asin):raise DomainError('ASIN无效')
    with database.transaction(True) as cur:
        ai = operator_accounts.read_ai(cur)
        cur.execute('''SELECT s.id FROM amazon_shops s WHERE s.id=%s AND s.status=1 AND s.region='na'
            AND s.marketplace_id=%s AND s.ads_profile_id IS NOT NULL AND EXISTS (
            SELECT 1 FROM amazon_listings l WHERE l.shop_id=s.id AND BINARY l.marketplace_id=BINARY s.marketplace_id
            AND BINARY l.asin=BINARY %s AND l.is_deleted=0 AND COALESCE(LOWER(l.parentage_level),'')<>'parent') FOR UPDATE''', (shop,repository.US,asin))
        if not cur.fetchone():raise DomainError('仅支持已配置Ads账户的美国站本店子ASIN',422)
        cur.execute('''INSERT INTO ai_operation_managed_asins (shop_id,marketplace_id,asin,actor_id,executor_user_id,created_at,updated_at)
            VALUES (%s,%s,%s,%s,%s,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)) ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id)''',
            (shop,repository.US,asin,positive_id(actor,'用户'),ai['id']))
        row = target(cur, cur.lastrowid)
        if row['enabled']:
            bind_owner(cur, row, ai, actor)
        return serialize_target(target(cur, row['id']))


def set_enabled(managed_id, body, actor=None):
    """暂停保留负责人；恢复或同步AI归属同事务预约交接，不调用商品/广告修改。"""
    if not isinstance(body,dict) or set(body) != {'enabled'} or type(body['enabled']) is not bool:
        raise DomainError('托管状态必须为启用或暂停')
    with database.transaction(True) as cur:
        chosen=positive_id(managed_id,'托管编号')
        row=target(cur,chosen)
        # 与人工分配统一店铺→托管→SKU顺序，不能先锁托管再争抢店铺。
        cur.execute('SELECT id FROM amazon_shops WHERE id=%s FOR UPDATE', (row['shop_id'],))
        row=target(cur,chosen,True)
        actor=positive_id(actor if actor is not None else row['actor_id'],'启用人员')
        if body['enabled']:
            bind_owner(cur,row,operator_accounts.read_ai(cur),actor)
        cur.execute('''UPDATE ai_operation_managed_asins SET enabled=%s,
            actor_id=IF(%s,%s,actor_id),updated_at=UTC_TIMESTAMP(3) WHERE id=%s''',
                    (body['enabled'],body['enabled'],actor,chosen))
        return serialize_target(target(cur,chosen))


def bind_owner(cur, managed, ai, actor):
    """在已锁店铺的配置事务内绑定AI及全部子SKU，任何交接冲突都回滚配置。"""
    resolve(cur,actor).require(managed["shop_id"])
    initiator=operator_accounts.get_user(cur,actor)
    if initiator['account_type']!='human':raise DomainError('开启托管需要实际人工操作人员',403)
    ownership_service.ensure_ai_owner(cur,managed['shop_id'],managed['marketplace_id'],managed['asin'],ai['id'],actor)
    cur.execute('UPDATE ai_operation_managed_asins SET executor_user_id=%s WHERE id=%s',(ai['id'],managed['id']))


def ownership_summary(cur, managed, products):
    """读取托管列表的实际当前/预约负责人，避免把托管开关冒充已经生效的负责人。"""
    result=[];now=utc_now()
    for product in products:
        scope=ownership_repository.scope(cur,{'identity_key':identity(int(managed['shop_id']),managed['marketplace_id'],product['sku'])})
        histories=ownership_repository.histories(cur,scope['id']) if scope else []
        current=ownership_repository.active_at(histories,now)
        future=[h for h in histories if h['effective_from_utc']>now]
        scheduled=future[0] if future else None
        result.append({'sku':product['sku'],'current_owner':current.get('owner_name') if current else None,
                       'current_owner_id':str(current['owner_user_id']) if current and current['owner_user_id'] else None,
                       'scheduled_owner':scheduled.get('owner_name') if scheduled else None,
                       'has_scheduled':scheduled is not None,
                       'scheduled_owner_id':str(scheduled['owner_user_id']) if scheduled and scheduled['owner_user_id'] else None,
                       'effective_date':scheduled['effective_from_utc'].replace(tzinfo=timezone.utc)
                           .astimezone(ZoneInfo(scheduled['business_timezone'])).date().isoformat() if scheduled else None})
    return result


def enabled_targets():
    """读取参与每日任务的配置编号，超上限明确拒绝。"""
    with database.transaction() as cur:
        cur.execute('SELECT id FROM ai_operation_managed_asins WHERE enabled=1 AND '+shop_scope().condition('shop_id')+' ORDER BY id LIMIT 1001')
        rows=cur.fetchall()
        if len(rows)>1000:raise DomainError('本轮启用托管超过1000个，请分批运行',422)
        return [str(r['id']) for r in rows]


def begin(managed, run_date, report_date, source, actor,run_mode='conv_real'):
    """只登记会话版每日运行；同ASIN同日复用已有任务，不重复收费。"""
    if run_mode!='conv_real':raise DomainError('仅支持当前会话版每日分析')
    if not managed.get('executor_user_id'):raise DomainError('旧托管尚未绑定AI，请先同步AI归属后运行',409)
    with database.transaction(True) as cur:
        target(cur,managed['id'],True)
        audit={'source':'AI','executor':operator_accounts.snapshot(operator_accounts.read_ai(cur,managed['executor_user_id'])),
               'initiated_by':operator_accounts.snapshot(operator_accounts.get_user(cur,actor))}
        cur.execute('''INSERT INTO ai_operation_daily_runs
            (managed_id,run_date,report_date,runtime_mode,trigger_source,status,actor_id,executor_user_id,audit_context_json,summary_json,message,started_at,updated_at)
            VALUES (%s,%s,%s,%s,%s,'preparing',%s,%s,%s,'{}','正在整理今日资料与历史调整',UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))
            ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id)''',
            (managed['id'],run_date,report_date,run_mode,source,actor,managed['executor_user_id'],dumps(audit)))
        cur.execute('SELECT * FROM ai_operation_daily_runs WHERE id=%s',(cur.lastrowid,))
        return serialize_run(cur.fetchone())


def update(run_id, status, message, plan_id=None, summary=None, done=False, *, task=None):
    """消费者写账本时核对当前租约。事后人工补发仍按独立审批流程更新。"""
    with database.transaction(True) as cur:
        if task is not None:
            if str(task['run_id'])!=str(run_id) or task['task_type']!='daily':
                raise DomainError('每日账本与队列任务不匹配',409)
            chat_tasks.fence(cur,task['id'],task['owner_token'],allow_stop=done)
        cur.execute('''UPDATE ai_operation_daily_runs SET status=%s,message=%s,plan_id=COALESCE(%s,plan_id),
            summary_json=COALESCE(%s,summary_json),updated_at=UTC_TIMESTAMP(3),
            completed_at=IF(%s,UTC_TIMESTAMP(3),completed_at) WHERE id=%s''',
            (status,message[:500],plan_id,dumps(summary) if summary is not None else None,done,run_id))


def get_run(run_id):
    """只读取得指定每日运行，不存在则返回业务错误。"""
    with database.transaction() as cur:
        cur.execute('SELECT * FROM ai_operation_daily_runs WHERE id=%s',(positive_id(run_id,'优化记录'),))
        row=cur.fetchone()
        if not row:raise DomainError('优化记录不存在',404)
        target(cur,row["managed_id"])
        return serialize_run(row)
