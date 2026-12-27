"""仅个人助手开启流式输出。保留工具调用分片，推送只包含公开文字。"""
from services.ai import database
import time
from services.ai.conversations import personal_access
from services.ai.tasks import chat_tasks
from services.listing_performance.common import DomainError


def snapshot(actor,tid,rev):
    with database.transaction() as cur:
        cur.execute("""SELECT t.id,t.conversation_id,t.status,t.phase,t.stream_rev,
            IF(t.stream_rev<>%s AND t.status='running',t.stream_text,NULL) stream_text
            FROM ai_tasks t JOIN ai_conversations c ON c.id=t.conversation_id
            WHERE t.id=%s AND t.actor_id=%s AND c.owner_user_id=%s AND c.state='active'""",(rev,tid,actor,actor))
        row=cur.fetchone()
    if not row:raise DomainError('任务不可用',404)
    return row


def events(actor,tid,revision):
    from services.ai.core.codec import dumps
    deadline=time.monotonic()+9
    previous=None
    recheck=time.monotonic()+3
    while time.monotonic()<deadline:
        row=snapshot(actor,tid,revision)
        state=(row['phase'],row['status'],row['stream_rev'])
        if time.monotonic()>=recheck:
            try:personal_access.require(actor,row['conversation_id'])
            except DomainError:return
            recheck=time.monotonic()+3
        if state!=previous:
            yield 'data: '+dumps(row)+'\n\n'
            previous=state
            revision=row['stream_rev']
        if row['status'] in chat_tasks.TERMINAL:return
        time.sleep(0.45)
    yield ': reconnect\n\n'
