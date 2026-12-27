"""只带回同账户、同商品、同可见范围的人工反馈，不共享私人会话。"""
import json
from services.ai import database
from services.ai.prompts import language


def attach(prepared, scope, owner):
    with database.transaction() as cur:
        cur.execute("""SELECT c.plan_id,c.action_ids_json,r.reason,r.created_at,p.result_json
            FROM ai_approval_reviews r JOIN ai_confirmations c ON c.id=r.confirmation_id
            JOIN ai_plans p ON p.id=c.plan_id WHERE r.scope_key=%s AND r.owner_id=%s
            AND r.created_at>=UTC_TIMESTAMP(3)-INTERVAL 7 DAY AND c.decision='reject'
            AND r.reason<>'' ORDER BY r.created_at DESC,r.confirmation_id DESC LIMIT 5""",(scope,owner))
        rows=cur.fetchall()
    if not rows:
        return
    entries=[]
    for row in rows:
        ids=json.loads(row['action_ids_json'])
        entries.append({'plan_id':str(row['plan_id']),'time':row['created_at'].isoformat(),
                        'reason':row['reason'],'actions':[a['ref'] for a in json.loads(row['result_json'])['actions']
                                                         if a['action_id'] in ids]})
    with language.bind(prepared['prompt_snapshot']['config']):
        prepared['scope']['approval_feedback']={'note':language.text('approvals.feedback'),'items':entries}
