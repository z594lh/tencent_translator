"""纯问答持久化和增量摘要；工具返回、附件、规则及旧memory不进入续聊记忆。"""
from services.ai import database
from services.ai.prompts.language import text as model_text

import json
from datetime import timedelta, timezone
from services.ai.prompts import prompt_settings
from ..providers.contracts import Failure, output_limited
from ..core.codec import digest,dumps
from services.listing_performance.common import DomainError

MAX_HISTORY_BYTES=60000
KEEP_TURNS=5
MAX_SOURCE_BYTES=90000
MAX_SUMMARY_CALLS=3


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
    from .queue import notify
    notify(cur,sid,task_id)
    return turn_id


def latest(cur,sid):
    """读取最后成功摘要并校验，失败版本不会替代旧记忆。"""
    cur.execute("SELECT * FROM ai_chat_summaries WHERE conversation_id=%s AND status='ready' ORDER BY id DESC LIMIT 1",(sid,));row=cur.fetchone()
    if row and digest(row['summary_text'])!=row['summary_hash']:raise DomainError(model_text('natural_history.81ec700b3063'),503)
    return row


def turns(cur,sid,after=0,limit=201,newest=False):
    """只读自然问答并逐对校验，不读取审计messages。"""
    order = 'DESC' if newest else 'ASC'
    cur.execute(f'SELECT * FROM ai_chat_turns WHERE conversation_id=%s AND id>%s ORDER BY id {order} LIMIT %s',(sid,after,limit))
    rows=list(cur.fetchall())
    if newest:rows.reverse()
    for row in rows:
        if digest([row['question'],row['answer']])!=row['content_hash']:raise DomainError(model_text('natural_history.7ff87cf3198a'),503)
    return rows


def dialogue(rows):
    """恢复准确user/assistant消息，不夹带计划JSON或数据库附件。"""
    return [message for row in rows for message in ({'role':'user','content':row['question']},{'role':'assistant','content':row['answer']})]


def memory_info(previous, rows, messages, usage):
    return {'summary_id':str(previous['id']) if previous else None,
            'covered_turn_id':str(previous['covered_turn_id']) if previous else None,
            'recent_turns':len(rows),'summary_calls':usage,'history_bytes':len(dumps(messages).encode('utf8'))}


def limited_context(session,previous,prefix,usage,reason,permitted):
    """原文仍在库中，按最新连续整组问答填入预算。"""
    permitted()
    after = previous['covered_turn_id'] if previous else 0
    with database.transaction() as cur:
        cur.execute('SELECT COUNT(*) n FROM ai_chat_turns WHERE conversation_id=%s AND id>%s',(session['id'],after))
        total = cur.fetchone()['n']
        recent = turns(cur,session['id'],after,30,newest=True)
    summary_omitted = bool(prefix and len(dumps(prefix).encode('utf8'))>MAX_HISTORY_BYTES)
    if summary_omitted:
        prefix = []
    kept = []
    for row in reversed(recent):
        candidate = [row,*kept]
        if len(dumps([*prefix,*dialogue(candidate)]).encode('utf8'))>MAX_HISTORY_BYTES:
            break
        kept = candidate
    messages = [*prefix,*dialogue(kept)]
    return messages,{**memory_info(previous,kept,messages,usage),'limited':True,
                     'omitted_turns':total-len(kept),'summary_omitted':summary_omitted,'reason':reason}


def context(session,invoke,permitted,prompt_snapshot=None):
    """前台只取已成功摘要和最近完整问答，后台才提供 invoke 并分批压缩。"""
    usage=[];frozen=prompt_snapshot or prompt_settings.snapshot()
    for _ in range(MAX_SUMMARY_CALLS+1):
        with database.transaction() as cur:
            previous=latest(cur,session['id']);rows=turns(cur,session['id'],previous['covered_turn_id'] if previous else 0)
        prefix=[{'role':'user','content':frozen['config']['prompts']['summary_prefix']+'\n'+previous['summary_text']}] if previous else []
        messages=[*prefix,*dialogue(rows)]
        if len(rows)<201 and len(rows)<=30 and len(dumps(messages).encode('utf8'))<=MAX_HISTORY_BYTES:
            return messages,memory_info(previous,rows,messages,usage)
        if invoke is None or len(usage)>=MAX_SUMMARY_CALLS or len(rows)<=KEEP_TURNS:
            return limited_context(session,previous,prefix,usage,'context_limit',permitted)
        batch=[]
        for row in rows[:-KEEP_TURNS]:
            if len(dumps([*prefix,*dialogue([*batch,row])]).encode('utf8'))>MAX_SOURCE_BYTES:break
            batch.append(row)
        if not batch:
            return limited_context(session,previous,prefix,usage,'context_limit',permitted)
        try:usage.append(summarize(session,previous,batch,invoke,permitted,frozen))
        except Failure as error:
            info=error.usage or {}
            return limited_context(session,previous,prefix,[*usage,*info.get('summary_calls',[])],error.code,permitted)
    raise DomainError(model_text('natural_history.67f1bd8245e4'),422)


def retry_batch(session,attempt,rows):
    """仅在北京时间跨日后补试已明确截断的范围。"""
    scheduled = session.get('summary_retry_at')
    if not scheduled or attempt['status']!='failed':
        return []
    beijing = timezone(timedelta(hours=8))
    failed_at = attempt.get('completed_at') or attempt['created_at']
    if scheduled.replace(tzinfo=timezone.utc).astimezone(beijing).date() <= failed_at.replace(tzinfo=timezone.utc).astimezone(beijing).date():
        return []
    usage = json.loads(attempt['usage_json'] or 'null')
    if not output_limited(usage):
        return []
    same_range = [row for row in rows if row['id']<=attempt['covered_turn_id']]
    return same_range[:max(1,len(same_range)//2)]


def summarize(session,previous,rows,invoke,permitted,prompt_snapshot=None):
    """登记后才发出摘要请求。同一覆盖位置最多一次自动补试。"""
    frozen=prompt_snapshot or prompt_settings.snapshot()
    previous_id = previous['id'] if previous else None
    permitted()
    with database.transaction(True) as cur:
        from services.ai.tasks import chat_tasks
        if session.get('task_id'):chat_tasks.fence(cur,session['task_id'],session.get('owner_token'))
        cur.execute("SELECT id FROM ai_conversations WHERE id=%s AND state='active' FOR UPDATE",(session['id'],))
        if not cur.fetchone():raise DomainError(model_text('natural_history.168acb3877ad'),409)
        current=latest(cur,session['id'])
        if (current['id'] if current else None)!=previous_id:raise DomainError(model_text('natural_history.f0d426251ab7'),409)
        cur.execute("""SELECT id,status,usage_json,created_at,completed_at,covered_turn_id FROM ai_chat_summaries
                       WHERE conversation_id=%s AND previous_id <=> %s ORDER BY id DESC LIMIT 1""",(session['id'],previous_id))
        old=cur.fetchone()
        key=None
        if old:
            if str(session.get('retry_summary_id'))==str(old['id']) and old['status'] in ('failed','unknown'):
                key=digest([session['id'],previous_id,'explicit-summary-retry',old['id']])
            else:
                rows=retry_batch(session,old,rows)
                if not rows:raise Failure('summary_blocked','历史摘要暂未更新')
                key=digest([session['id'],previous_id,'next-day-summary-retry'])
            cur.execute('SELECT id FROM ai_chat_summaries WHERE request_key=%s',(key,))
            if cur.fetchone():raise Failure('summary_blocked','摘要补试已登记')
        elif session.get('retry_summary_id') and not session.get('retry_consumed'):
            raise Failure('summary_blocked','原摘要已更新')
        session['retry_consumed']=True
        source={'previous_summary':previous['summary_text'] if previous else None,'dialogue':dialogue(rows)}
        hashed=digest(source)
        key=key or digest([session['id'],previous_id,rows[-1]['id'],hashed])
        messages=[{'role':'system','content':frozen['config']['prompts']['summary_system']},
                  {'role':'user','content':dumps(source)}]
        cur.execute('''INSERT INTO ai_chat_summaries(conversation_id,task_id,request_key,previous_id,covered_turn_id,source_hash,status,input_json,created_at)
            VALUES(%s,%s,%s,%s,%s,%s,'registered',%s,UTC_TIMESTAMP(3))''',
            (session['id'],session.get('task_id'),key,previous['id'] if previous else None,rows[-1]['id'],hashed,dumps(messages)))
        sid=cur.lastrowid
    usage=None
    try:
        reply,usage=invoke(None,{'messages':messages,'summary':True,'_audit':dict(conversation_id=session['id'],summary_id=sid)});permitted()
        value=reply.get('content') if isinstance(reply,dict) else None
        if not isinstance(value,str) or not value.strip() or reply.get('tool_calls'):raise Failure('invalid_output',model_text('natural_history.7d708768d11d'),usage)
        with database.transaction(True) as cur:
            if session.get('task_id'):chat_tasks.fence(cur,session['task_id'],session.get('owner_token'))
            cur.execute("SELECT id FROM ai_conversations WHERE id=%s AND state='active' FOR UPDATE",(session['id'],))
            if not cur.fetchone():raise DomainError(model_text('natural_history.e816a58b31c9'),409)
            current=latest(cur,session['id'])
            if (current['id'] if current else None)!=(previous['id'] if previous else None):raise DomainError(model_text('natural_history.646a5c3a817d'),409)
            cur.execute('SELECT id,content_hash FROM ai_chat_turns WHERE conversation_id=%s AND id IN ('+','.join(['%s']*len(rows))+') ORDER BY id',tuple([session['id'],*[r['id'] for r in rows]]))
            if [(r['id'],r['content_hash']) for r in cur.fetchall()]!=[(r['id'],r['content_hash']) for r in rows]:raise DomainError(model_text('natural_history.ef0257d03dee'),409)
            # 持久化语句属于固定业务逻辑，不能由提示词配置提供。
            cur.execute("""UPDATE ai_chat_summaries SET status='ready',summary_text=%s,
                summary_hash=%s,usage_json=%s,message='历史问答压缩完成',completed_at=UTC_TIMESTAMP(3)
                WHERE id=%s AND status='registered'""",(value,digest(value),dumps(usage),sid))
        return {'summary_id':str(sid),**usage}
    except Exception as error:
        code=error.code if isinstance(error,Failure) else 'unknown'
        usage=(error.usage or usage) if isinstance(error,Failure) else usage
        message=str(error) if isinstance(error,(DomainError,Failure)) else model_text('natural_history.96e8ee2ad10e')
        with database.transaction(True) as cur:
            cur.execute("UPDATE ai_chat_summaries SET status=%s,usage_json=%s,message=%s,completed_at=UTC_TIMESTAMP(3) WHERE id=%s AND status='registered'",('unknown' if code=='unknown' else 'failed',dumps(usage),message[:500],sid))
        billable = (usage or {}).get('billable',True)
        receipt = {'summary_id':str(sid),'billable':billable,**(usage or {})}
        raise Failure('summary_failed',message,{'summary_id':str(sid),'summary_calls':[receipt],'billable':billable}) from None


def describe(sid):
    """页面只读摘要覆盖与独立用量，不启动压缩。"""
    with database.transaction() as cur:
        row=latest(cur,sid)
        cur.execute("SELECT state FROM ai_memory_jobs WHERE conversation_id=%s",(sid,))
        job=cur.fetchone()
        cur.execute('SELECT COUNT(*) n FROM ai_chat_turns WHERE conversation_id=%s AND id>%s',(sid,row['covered_turn_id'] if row else 0));count=cur.fetchone()['n']
        cur.execute('SELECT id,status,message,created_at,usage_json FROM ai_chat_summaries WHERE conversation_id=%s ORDER BY id DESC LIMIT 1',(sid,));last=cur.fetchone()
    if last:
        last['id']=str(last['id']);raw=last.pop('usage_json');last['usage']=json.loads(raw) if raw else None
    return {'job_state':job['state'] if job else None,'summary_id':str(row['id']) if row else None,'summary':row['summary_text'] if row else '',
            'covered_turn_id':str(row['covered_turn_id']) if row else None,'recent_turns':count,'last_attempt':last,
            'note':model_text('natural_history.598d6bf341c1')}


def search(sid,query,offset,limit,max_bytes=96000):
    """本会话检索完整问答，不返回原资料/工具协议。"""
    where='conversation_id=%s';params=[sid]
    if query:where+=' AND (LOCATE(%s,question)>0 OR LOCATE(%s,answer)>0)';params.extend([query,query])
    with database.transaction() as cur:
        cur.execute('SELECT COUNT(*) n FROM ai_chat_turns WHERE '+where,tuple(params));count=cur.fetchone()['n']
        cur.execute('SELECT id,question,answer,created_at,completed_at FROM ai_chat_turns WHERE '+where+' ORDER BY id DESC LIMIT %s OFFSET %s',tuple([*params,limit,offset]));rows=list(cur.fetchall())
    from services.ai.tools.data import fit
    requested=len(rows);rows=fit(rows,max(0,max_bytes-1500))
    return {'rows':rows,'total':count,'returned':len(rows),'offset':offset,'has_more':offset+len(rows)<count,
            'byte_limited':len(rows)<requested,'next_offset':offset+len(rows) if rows and offset+len(rows)<count else None,
            'reason':model_text('natural_history.4ceb170c8c29') if requested and not rows else None,
            'note':model_text('natural_history.2e57ed9461a7')}
