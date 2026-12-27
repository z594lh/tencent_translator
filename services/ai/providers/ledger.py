"""每个真实调用独立登记，调用后业务校验失败也保留费用。"""
from services.ai import database
from services.ai.core.codec import dumps
from .contracts import Failure

FIELDS=('request_id','returned_model','elapsed_ms','http_status','finish_reason','stop_kind','error_category','prompt_tokens',
        'completion_tokens','total_tokens','prompt_cache_hit_tokens','prompt_cache_miss_tokens','cache_write_tokens','cache_writes','billable')


def record(spec,origin,invoke):
    meta=dict(provider=spec['provider'],requested_model=spec['model'],policy_version=spec.get('policy_version',0))
    try:
        with database.transaction(True) as cur:
            actor,name=origin.get('actor_id'),None
            task=origin.get('task_id')
            if task:
                cur.execute('SELECT actor_id,actor_name FROM ai_tasks WHERE id=%s AND conversation_id=%s',
                            (task,origin['conversation_id']))
                row=cur.fetchone()
                if row and (not actor or actor==row['actor_id']):
                    actor,name=row['actor_id'],row['actor_name']
            if actor and not name:
                cur.execute("SELECT COALESCE(NULLIF(nickname,''),username) name FROM users WHERE id=%s",(actor,))
                name=(cur.fetchone() or {}).get('name')
            cur.execute("""INSERT INTO ai_model_requests
                (conversation_id,task_id,plan_id,summary_id,round_no,actor_id,actor_name,scene,provider,model,
                 credential_slot,policy_version,status,usage_json,request_snapshot,created_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'pending',%s,%s,UTC_TIMESTAMP(3))""",
                (origin['conversation_id'],task,origin.get('plan_id'),origin.get('summary_id'),origin.get('round_no',0),
                 actor,name,spec['scene'],spec['provider'],spec['model'],spec.get('credential','default'),
                 meta['policy_version'],dumps(meta),dumps(origin['snapshot']) if origin.get('snapshot') else None))
            rid=cur.lastrowid
    except Exception:
        raise Failure('registration','模型请求登记失败，未发送',{'billable':False}) from None
    status,usage='unknown',{}
    try:
        reply,usage=invoke()
        status='completed'
        return reply,usage
    except Failure as exc:
        usage=exc.usage or {'billable':exc.code!='configuration'}
        status='unknown' if exc.code=='unknown' else 'failed'
        raise
    finally:
        meta.update({k:usage[k] for k in FIELDS if k in usage})
        try:
            with database.transaction(True) as cur:
                cur.execute("""UPDATE ai_model_requests SET status=%s,usage_json=%s,completed_at=UTC_TIMESTAMP(3)
                               WHERE id=%s""",(status,dumps(meta),rid))
        except Exception:
            # 不因统计故障丢弃已经付费的回答，也不重新调用。
            import logging
            logging.getLogger(__name__).error('模型回执写入失败 request_id=%s',rid)
