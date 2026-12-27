"""同会话只保留一份压缩待办，摘要调用的不可变凭据仍在摘要表。"""
from services.ai import database
from services.listing_performance.common import DomainError, positive_id


def notify(cur, sid, task_id):
    """随问答事务提交。运行中收到新问题只标记再次检查，不覆盖补试授权。"""
    cur.execute("""INSERT INTO ai_memory_jobs(conversation_id,source_task_id,available_at,updated_at)
        VALUES(%s,%s,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)) ON DUPLICATE KEY UPDATE
        source_task_id=VALUES(source_task_id),pending=(state='running'),
        state=IF(state='running','running','queued'),updated_at=UTC_TIMESTAMP(3)""",(sid,task_id))


def retry(actor, sid, body):
    from services.ai.conversations import personal_access
    session=personal_access.require(actor,sid)
    if not isinstance(body,dict) or body.get('confirm_ai') is not True:
        raise DomainError('请确认摘要补试')
    attempt=positive_id(body.get('summary_id'),'摘要')
    with database.transaction(True) as cur:
        cur.execute("""SELECT id FROM ai_conversations
            WHERE id=%s AND state='active' AND owner_user_id=%s FOR UPDATE""",(session['id'],actor))
        if not cur.fetchone():raise DomainError('会话不可用',409)
        cur.execute("""SELECT id,status FROM ai_chat_summaries
            WHERE conversation_id=%s ORDER BY id DESC LIMIT 1""",(sid,))
        last=cur.fetchone()
        if not last or last['id']!=attempt or last['status'] not in ('failed','unknown'):
            raise DomainError('摘要状态已经变化，请刷新',409)
        cur.execute("SELECT state FROM ai_memory_jobs WHERE conversation_id=%s FOR UPDATE",(sid,))
        job=cur.fetchone()
        if job and job['state']=='running':raise DomainError('正在整理记忆，请稍后刷新',409)
        cur.execute("""INSERT INTO ai_memory_jobs(conversation_id,requested_by,retry_summary_id,available_at,updated_at)
            VALUES(%s,%s,%s,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)) ON DUPLICATE KEY UPDATE
            requested_by=VALUES(requested_by),retry_summary_id=VALUES(retry_summary_id),
            state='queued',available_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3)""",(sid,actor,attempt))
    return {'state':'queued'}


def recover():
    """仅在拿到独占消费者锁后执行。不重发已登记但没有可靠回执的请求。"""
    with database.transaction(True) as cur:
        cur.execute("""UPDATE ai_chat_summaries SET status='unknown',completed_at=UTC_TIMESTAMP(3),
            message='消费者中断，摘要可能已计费' WHERE status='registered'""")
        cur.execute("""UPDATE ai_memory_jobs SET state='queued',updated_at=UTC_TIMESTAMP(3)
            WHERE state='running'""")


def claim():
    with database.transaction(True) as cur:
        cur.execute("""SELECT * FROM ai_memory_jobs WHERE state='queued' AND available_at<=UTC_TIMESTAMP(3)
            ORDER BY available_at,conversation_id LIMIT 1 FOR UPDATE""")
        job=cur.fetchone()
        if job:
            cur.execute("""UPDATE ai_memory_jobs SET state='running',pending=0,updated_at=UTC_TIMESTAMP(3)
                WHERE conversation_id=%s""",(job['conversation_id'],))
        return job


def finish(job,state,delay=0):
    with database.transaction(True) as cur:
        cur.execute("""UPDATE ai_memory_jobs SET state=IF(pending=1,'queued',%s),
            requested_by=NULL,retry_summary_id=NULL,pending=0,
            available_at=DATE_ADD(UTC_TIMESTAMP(3),INTERVAL %s SECOND),updated_at=UTC_TIMESTAMP(3)
            WHERE conversation_id=%s AND state='running'""",(state,delay,job['conversation_id']))
