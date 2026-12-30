"""仅返回管理元数据。不查询提问、回复、会话标题、工具内容或图片。"""
from datetime import datetime,timedelta,timezone
from services.ai import database
from services.ai.workspace.access import session_visibility
from services.permissions.shop_scope import current as shop_scope
from services.ai.billing import reports
from services.ai.tasks.chat_tasks import health
from core.validation import DomainError


def usage(days):
    """旧版接口继续使用滚动时段，共用流水与计价入口。"""
    if days not in ('1','7','30'):
        raise DomainError('请选择最近 1、7 或 30 天',422)
    since=datetime.now(timezone.utc).replace(tzinfo=None)-timedelta(days=int(days))
    with database.transaction() as cur:
        rows=reports.read(cur,reports.policies(cur),since)
        return reports.aggregate(rows,reports.GROUPS['legacy'])


def tasks(status, page):
    if status not in ('','queued','running','failed','unknown','completed','cancelled') or not 1<=page<=10000:
        raise DomainError('无效的状态或页码',422)
    with database.transaction() as cur:
        visible = session_visibility()
        source = ' FROM ai_tasks t LEFT JOIN ai_conversations c ON c.id=t.conversation_id WHERE '
        source += '('+visible+' OR (t.conversation_id IS NULL AND EXISTS (SELECT 1 FROM ai_operation_managed_asins m WHERE m.id=t.managed_id AND '+shop_scope().condition('m.shop_id')+')))'
        cur.execute('SELECT t.status,COUNT(*) n'+source+' GROUP BY t.status')
        counts={r['status']:r['n'] for r in cur.fetchall()}
        cur.execute('SELECT j.state,COUNT(*) n FROM ai_memory_jobs j LEFT JOIN ai_conversations c ON c.id=j.conversation_id WHERE '+visible+' GROUP BY j.state')
        memory={r['state']:r['n'] for r in cur.fetchall()}
        cur.execute("""SELECT CAST(t.id AS CHAR) id,t.task_type,t.chat_mode,t.actor_name,
            (t.task_type='chat' AND c.owner_user_id IS NULL AND t.product_scope=t.scope_key) guidance,
            CAST(t.conversation_id AS CHAR) session_id,t.status,t.phase,t.error_code,t.created_at,
            TIMESTAMPDIFF(SECOND,started_at,COALESCE(completed_at,UTC_TIMESTAMP())) elapsed
            """+source+(' AND t.status=%s ' if status else '')+
            ' ORDER BY t.id DESC LIMIT 20 OFFSET %s',([status] if status else [])+[(page-1)*20])
        rows=cur.fetchall()
    return {'counts':counts,'memory':memory,'worker':health(),'list':rows,
            'total':counts.get(status,0) if status else sum(counts.values())}
