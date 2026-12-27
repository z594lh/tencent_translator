"""独立的低优先级摘要消费者。只使用自然问答，不允许工具或平台写入。"""
from datetime import datetime, timezone
from services.ai.conversations import conversation_queries
from services.ai.prompts import language, prompt_settings
from services.ai.workspace import binding
from services.ai.conversations import personal_access
from services.listing_performance.common import DomainError
from services.ai.providers import registry
from services.ai.providers.contracts import Failure, output_limited
from services.ai.core.budget import size
from . import queue, history as natural_history


def authorized(job):
    session, target = conversation_queries.require_session(job['conversation_id'])
    if session['state']!='active':
        raise DomainError('会话已归档',409)
    owner = session.get('owner_user_id')
    if owner:
        if job['requested_by'] and job['requested_by']!=owner:
            raise DomainError('补试人员变化',403)
        return personal_access.require(owner,session['id'])
    return binding.summary_session(job,session,target)


def process(job, stopping, invoke=None):
    state,delay='failed',0
    try:
        session=authorized(job)
        session.update(retry_summary_id=job['retry_summary_id'],summary_retry_at=datetime.now(timezone.utc))
        frozen=prompt_settings.snapshot()
        spec=registry.resolve('summary')
        def permitted():
            if stopping():raise DomainError('消费者正在停止',409)
            authorized(job)
        def call(data, request):
            permitted()
            request['_audit'].update(task_id=job.get('source_task_id'),actor_id=job.get('requested_by') or session.get('owner_user_id'))
            answer,usage=(invoke or registry.analyze)(data,{**request,'model_spec':spec})
            return answer,{**usage,'input_bytes':size(request['messages']),'prompt_version':frozen['version_id'],
                           'model':spec['model'],'provider':spec['provider']}
        with language.bind(frozen['config']):
            _, info=natural_history.context(session,call,permitted,frozen)
        reason=info.get('reason')
        if reason in ('summary_failed','summary_blocked'):
            last=natural_history.describe(session['id'])['last_attempt'] or {}
            state='unknown' if last.get('status') in ('registered','unknown') else 'failed'
            if reason=='summary_failed' and output_limited(last.get('usage')):
                state,delay='queued',86400
        elif reason=='context_limit' and len(info['summary_calls'])>=natural_history.MAX_SUMMARY_CALLS:
            state,delay='queued',5
        else:
            state='idle'
    except (DomainError,Failure):
        state='failed'
    finally:
        queue.finish(job,state,delay)
