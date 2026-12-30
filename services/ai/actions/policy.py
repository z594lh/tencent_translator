"""按行动冻结策略。发布只追加，执行时再次检查当前有效权限与策略。"""
import json
from decimal import Decimal
from services.ai import database
from services.ai.core.codec import digest, dumps
from services.ai.prompts import language
from core.validation import DomainError
from .registry import ACTIONS, LEGACY, defaults

LIMITED = {'listing_price_update','ads_budget_update','ads_bid_update'}


def current(cur, lock=False):
    cur.execute('SELECT * FROM ai_action_policies ORDER BY revision DESC LIMIT 1' + (' FOR UPDATE' if lock else ''))
    row = cur.fetchone()
    config = json.loads(row['config_json']) if row else {}
    if row and digest(config) != row['config_hash']:
        raise DomainError('行动配置校验失败，请检查发布记录', 503)
    return {'revision': int(row['revision']) if row else 0,
            'rules': {k: {**defaults(k), 'max_percent': None, 'version': 0, **config.get(k,{})} for k in ACTIONS}}


def snapshot():
    with database.transaction() as cur:
        return current(cur)


def publish(body, actor):
    if not isinstance(body,dict) or set(body) != {'revision','kind','rule'} or type(body['revision']) != int:
        raise DomainError('请刷新后重新编辑')
    kind, rule = body['kind'], body['rule']
    if not isinstance(kind,str) or kind not in ACTIONS or not isinstance(rule,dict) or set(rule) != {'personal','daily','description','max_percent'}:
        raise DomainError('行动或配置字段无效')
    if rule['personal'] not in ('off','confirm') or rule['daily'] not in ('off','confirm','auto'):
        raise DomainError('无效的审批策略')
    if rule['daily']=='auto' and not ACTIONS[kind].auto_allowed:
        raise DomainError('该操作须由人工审批')
    limit=rule['max_percent']
    if limit is not None and (kind not in LIMITED or type(limit)!=int or not 1<=limit<=1000):
        raise DomainError('单次相对变动上限须为 1～1000 的整数百分比')
    desc=rule['description']
    if not isinstance(desc,str) or not desc.strip() or len(desc)>800 or any(ord(ch)<32 and ch!='\n' for ch in desc):
        raise DomainError('行动说明需为 1～800 字')
    with database.transaction(True) as cur:
        # 首次发布也需要稳定的锁对象，不依赖空表的间隙锁。
        cur.execute("SELECT id FROM permissions WHERE code='ai_actions:edit' FOR UPDATE")
        if not cur.fetchone():
            raise DomainError('未安装行动权限',503)
        state=current(cur,True)
        if body['revision']!=state['revision']:
            raise DomainError('策略已更新，请刷新后再保存',409)
        config=state['rules']
        config[kind]={**rule,'version':config[kind]['version']+1}
        # 未发布的默认说明继续跟随提示词管理。
        saved={k:v for k,v in config.items() if v['version']}
        cur.execute('INSERT INTO ai_action_policies(config_json,config_hash,actor_id,created_at) VALUES(%s,%s,%s,UTC_TIMESTAMP(3))',
                    (dumps(saved),digest(saved),actor))
        return {'revision':cur.lastrowid}


def listing(editable):
    from services.ai.prompts import prompt_settings
    with language.bind(prompt_settings.snapshot()['config']):
        state=snapshot()
        with database.transaction() as cur:
            cur.execute("""SELECT JSON_UNQUOTE(JSON_EXTRACT(action_json,'$.kind')) kind,
                    COUNT(*) total,SUM(status='confirmed') confirmed,
                    SUM(status IN ('not_sent','rejected','conflict')) failed
                    FROM ai_executions WHERE runtime_mode='real' AND JSON_VALID(action_json)
                    GROUP BY JSON_UNQUOTE(JSON_EXTRACT(action_json,'$.kind'))""")
            stats={r['kind']:{n:int(r[n]) for n in ('total','confirmed','failed')} for r in cur.fetchall()}
            cur.execute("""SELECT revision,actor_id,created_at,config_json FROM ai_action_policies ORDER BY revision DESC LIMIT 13""")
            history=cur.fetchall()
            for i,row in enumerate(history[:12]):
                old=json.loads(history[i+1]['config_json']) if i+1<len(history) else {}
                row['name']='、'.join(ACTIONS[k].name for k,v in json.loads(row.pop('config_json')).items()
                                     if k in ACTIONS and old.get(k)!=v)
            history=history[:12]
        return {'editable':editable,'revision':state['revision'],'history':history,'items':[
            {'kind':k,'name':v.name,'risk':v.risk,'permission':v.business,'parameters':v.parameters,
             'limit_supported':k in LIMITED,'auto_allowed':v.auto_allowed,'rule':state['rules'][k],
             'default_description':defaults(k)['description'],'stats':stats.get(k,dict(total=0,confirmed=0,failed=0))}
            for k,v in ACTIONS.items()]}


def within_limit(action,rule):
    cap=rule.get('max_percent')
    if cap is None:return True
    before=Decimal(str(action['before']))
    return before>0 and abs(Decimal(str(action['after']))-before)*100<=before*cap


def approval(action, data, daily):
    rule=data['action_policy']['rules'][action['kind']]
    mode=rule['daily' if daily else 'personal']
    if mode=='off' or not within_limit(action,rule):
        raise DomainError(language.text('actions.scope'),422)
    return {'policy_version':rule['version'],'approval':mode,'risk':ACTIONS[action['kind']].risk}


def invalid(action, rules, daily, codes=None):
    """按对应业务权限限制人工审批。只有明确的自动授权可不经人工发送。"""
    kind=action['kind']
    if kind not in rules:return '未登记的行动'
    rule=rules[kind]
    mode=rule['daily' if daily else 'personal']
    if mode=='off' or mode!=action.get('approval','auto' if daily else 'confirm'):
        return '审批要求已变化，请重新生成方案'
    if rule['version']!=action.get('policy_version',0) or not within_limit(action,rule):
        return '行动策略已更新，请重新生成方案'
    if kind not in LEGACY and 'policy_version' not in action:
        return '缺少行动版本'
    if codes is not None:
        required={ACTIONS[kind].business,'ai_chat:execute'}
        if 'cpc:manage' in required:required.add('amazon_listings:page')
        if daily:required.add('ai_operations:manage')
        missing=required-set(codes)
        if missing:return '缺少权限：'+ '、'.join(sorted(missing))


def guard(plan,action,proof):
    from services.ai.workspace import access
    if not proof:raise DomainError('缺少操作身份',403)
    daily=plan['ai_call']['prompt']['conversation']['purpose']=='daily'
    human=bool(proof.get('confirmation_id'))
    actor=proof['initiated_by']['id']
    if not human and (not daily or action.get('approval','auto')!='auto'):
        raise DomainError('此项必须先由人工确认',403)
    access.for_actor(actor).require(plan['dataset']['content']['identity']['id'])
    codes=access.authorize(actor,'ai_chat:execute' if human else 'ai_operations:manage')
    why=invalid(action,snapshot()['rules'],daily,codes if human else None)
    if why:raise DomainError(why,403)
