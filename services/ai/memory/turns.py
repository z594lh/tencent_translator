"""将自然问答及后续记忆整理信号放在同一事务中。"""
from services.ai.prompts.language import text as model_text
from ..core.codec import digest
from core.validation import DomainError


def notify(cur, sid, task_id):
    """随问答事务提交。运行中收到新问题只标记再次检查，不覆盖补试授权。"""
    cur.execute("""INSERT INTO ai_memory_jobs(conversation_id,source_task_id,available_at,updated_at)
        VALUES(%s,%s,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)) ON DUPLICATE KEY UPDATE
        source_task_id=VALUES(source_task_id),pending=(state='running'),
        state=IF(state='running','running','queued'),updated_at=UTC_TIMESTAMP(3)""",(sid,task_id))


def save(cur,session,source_key,question,answer,source,actor_name,task_id=None,plan_id=None,created_at=None):
    """在原任务完成事务保存准确自然问答；同来源不同内容拒绝覆盖。"""
    if not isinstance(question,str) or not question.strip() or not isinstance(answer,str) or not answer.strip():raise DomainError(model_text('natural_history.a99388353f1a'),422)
    hashed=digest([question,answer]);sid=session['id'] if isinstance(session,dict) else session
    cur.execute('SELECT id,content_hash FROM ai_chat_turns WHERE source_key=%s',(source_key,));old=cur.fetchone()
    if old:
        if old['content_hash']!=hashed:raise DomainError(model_text('natural_history.2907d132104c'),409)
        return old['id']
    cur.execute('''INSERT INTO ai_chat_turns(conversation_id,source_key,task_id,plan_id,question,answer,content_hash,source,actor_name,created_at,completed_at)
        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,COALESCE(%s,UTC_TIMESTAMP(3)),UTC_TIMESTAMP(3))''',
        (sid,source_key,task_id,plan_id,question,answer,hashed,source,(actor_name or 'ERP')[:100],created_at))
    turn_id=cur.lastrowid
    notify(cur,sid,task_id)
    return turn_id
