"""独立流水优先，历史回执按来源去重。查询不读取聊天正文、图片或供应商原始输出。"""
import json
from datetime import timedelta
from services.ai.core.codec import digest
from services.ai.workspace.access import session_visibility
from .pricing import tariff, split, quote

FIELDS=('provider','requested_model','policy_version','prompt_tokens','completion_tokens',
        'prompt_cache_hit_tokens','prompt_cache_miss_tokens','cache_write_tokens','cache_writes',
        'elapsed_ms','request_id','billable')
BJ=timedelta(hours=8)


def columns(field,path='$'):
    return ','.join("JSON_EXTRACT("+field+",'"+path+"."+k+"') AS "+k for k in FIELDS)


def policies(cur):
    cur.execute('SELECT id,config_json FROM ai_model_policies ORDER BY id DESC')
    return {row['id']:json.loads(row['config_json']) for row in cur.fetchall()}


def read(cur,versions,start=None,end=None):
    # 各来源均按 UTC 过滤，保留历史没有登记策略、没有拆分缓存的真实状态。
    def bounds(alias):
        return (' AND '+alias+'.created_at>=%s' if start else '')+(' AND '+alias+'.created_at<%s' if end else '')
    args=tuple(x for x in (start,end) if x)*3
    visible = session_visibility()
    scope = '' if visible == '1=1' else ' WHERE EXISTS (SELECT 1 FROM ai_conversations c WHERE c.id=q.conversation_id AND '+visible+')'
    cur.execute("""SELECT q.*,e.policy_version extra_version,e.usage_hash,e.amount extra_amount,e.currency extra_currency
      FROM (
        SELECT CONCAT('request:',r.id) source_key,r.created_at,r.conversation_id,r.task_id,r.round_no,
               r.actor_id,r.actor_name,r.scene,r.credential_slot,r.status state,"""+columns('r.usage_json')+"""
          FROM ai_model_requests r WHERE 1=1 """+bounds('r')+"""
        UNION ALL SELECT CONCAT('message:',m.id),m.created_at,m.conversation_id,m.task_id,m.round_no,
              t.actor_id,t.actor_name,CASE WHEN t.task_type='daily' THEN 'daily'
              WHEN c.owner_user_id IS NULL AND t.task_type='chat' AND t.product_scope=t.scope_key THEN 'guidance'
              WHEN c.owner_user_id IS NULL THEN 'legacy_shared'
              WHEN t.chat_mode='proposal' THEN 'proposal' ELSE 'personal' END,
              NULL,IF(JSON_EXTRACT(m.payload_json,'$.error_code') IS NULL,'completed','failed'),
              """+columns('m.payload_json','$.usage')+"""
          FROM ai_messages m JOIN ai_conversations c ON c.id=m.conversation_id
          LEFT JOIN ai_tasks t ON t.id=m.task_id
          WHERE m.event_type='model_response' """+bounds('m')+"""
            AND NOT EXISTS (SELECT 1 FROM ai_model_requests r WHERE r.conversation_id=m.conversation_id
                AND r.task_id <=> m.task_id AND r.round_no=m.round_no AND r.summary_id IS NULL
                AND (m.task_id IS NOT NULL OR r.plan_id=m.plan_id))
            AND JSON_LENGTH(m.payload_json,'$.usage')>0
        UNION ALL SELECT CONCAT('summary:',s.id),s.created_at,s.conversation_id,s.task_id,0,t.actor_id,t.actor_name,
              'summary',NULL,s.status,"""+columns('s.usage_json')+"""
          FROM ai_chat_summaries s LEFT JOIN ai_tasks t ON t.id=s.task_id
          WHERE NOT EXISTS (SELECT 1 FROM ai_model_requests r WHERE r.summary_id=s.id) """+bounds('s')+"""
      ) q LEFT JOIN ai_usage_estimates e ON e.source_key=q.source_key """+scope+""" ORDER BY q.created_at DESC,q.source_key DESC""",args)
    for row in cur.fetchall():
        values={k:json.loads(row[k]) if isinstance(row[k],str) else row[k] for k in FIELDS if row[k] is not None}
        if values.get('billable') is False:
            continue
        provider,model=values.get('provider'),values.get('requested_model')
        version=values.get('policy_version')
        tokens=split(values)
        at=(row['created_at']+BJ).isoformat(' ',timespec='seconds')
        cost=quote(tokens,tariff(versions.get(version),provider,model,at))
        stamp=digest(values)
        supplemental=row['extra_version']
        if supplemental and stamp==row['usage_hash'] and 'amount' not in cost:
            extra=quote(tokens,tariff(versions.get(supplemental),provider,model,at))
            if extra.get('amount')==row['extra_amount'] and extra.get('currency')==row['extra_currency']:
                cost=extra
                cost['estimated_version']=supplemental
        yield dict(id=row['source_key'],stamp=stamp,at=at,
                   actor_id=str(row['actor_id'] or 'unknown'),actor=row['actor_name'] or '未记录',
                   session=str(row['conversation_id'] or ''),scene=row['scene'],task=str(row['task_id'] or ''),
                   provider=provider or '未记录',model=model or '未记录',slot=row['credential_slot'] or '未记录',
                   state=row['state'],round=row['round_no'],elapsed=values.get('elapsed_ms'),
                   request=values.get('request_id'),version=version,locked=bool(supplemental),**tokens,**cost)
