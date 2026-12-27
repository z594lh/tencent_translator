"""广告行动只接受本轮读取的模板和参数，不接收模型提供的账号、ID 或请求体。"""
import json
import re
from decimal import Decimal
from services.ai import database
from services.ai.core.codec import digest
from services.ai.prompts.language import text
from services.listing_performance.common import DomainError
from services.ads_creation_validation import STRATEGIES
from .registry import ACTIONS
from . import policy


def visible(ctx, rows):
    frozen = ctx.data.get('action_policy')
    if not frozen:
        return rows
    result = {}
    for key, row in rows.items():
        rule = frozen['rules'].get(row['kind'])
        if not rule:
            result[key] = row
            continue
        mode = rule['daily' if ctx.purpose == 'daily' else 'personal']
        if mode != 'off':
            result[key] = dict(row, approval=mode, description=rule['description'], max_percent=rule['max_percent'])
    return result


def build(content):
    identity, entities = content['identity'], content['current_settings']
    rows = {}
    if not identity.get('ads_profile_id') or len(identity['skus']) != 1 or identity['currency'] != 'USD':
        return rows
    sku = identity['skus'][0]

    def add(kind, sub, label, evidence, before=None):
        ref = kind + ':' + evidence
        rows[ref] = dict(ref=ref, kind=kind, label=str(label), subject=sub, before=before,
                         unit='parameters', parameters=list(ACTIONS[kind].parameters), evidence_refs=[evidence])

    def negatives(sub, label, evidence):
        for suffix in ('exact','phrase','product'):
            if suffix == 'product' and sub['scope']=='campaign' and sub['targeting_type']!='AUTO':
                continue
            add('ads_negative_'+suffix, sub, label, evidence)

    def active(row):
        return str(row.get('state')).upper() in ('ENABLED','PAUSED')

    add('ads_campaign_create', dict(scope='shop', sku=sku), sku, 'listing:'+digest(sku)[:16])
    for campaign in entities['campaigns']:
        if not active(campaign):
            continue
        cid = str(campaign['campaign_id'])
        targeting = str(campaign.get('targeting_type')).upper()
        members = [p for p in entities['products'] if str(p['campaign_id']) == cid and active(p)]
        if targeting not in ('MANUAL','AUTO') or not members or any(
                p.get('sku') != sku or p.get('asin') not in ('', None, identity['asin']) for p in members):
            continue
        base = dict(campaign_id=cid, campaign_name=campaign.get('name'), targeting_type=targeting,
                    scope='campaign', sku=sku)
        label, ref = campaign.get('name') or cid, 'campaign:'+cid
        negatives(base,label,ref)
        add('ads_campaign_state',base,label,ref,[campaign['state'].upper()])
        add('ads_group_create',base,label,ref)
        bid = campaign.get('bidding')
        if isinstance(bid,str):
            try:
                bid=json.loads(bid)
            except ValueError:
                bid=None
        if isinstance(bid,dict) and bid.get('strategy') in STRATEGIES:
            add('ads_strategy_update',base,label,ref,[bid['strategy']])
        for group in entities['groups']:
            if str(group['campaign_id'])!=cid or not active(group):
                continue
            gid=str(group['ad_group_id'])
            sub=dict(base,scope='group',ad_group_id=gid,group_name=group.get('name'))
            name=label+' / '+(group.get('name') or gid)
            group_ref='group:'+gid
            if not any(str(p['ad_group_id'])==gid for p in members):
                add('ads_product_create',sub,name,group_ref)
                continue
            negatives(sub,name,group_ref)
            add('ads_group_state',sub,name,group_ref,[group['state'].upper()])
            for entity in ('keyword','target'):
                opposite = 'targets' if entity=='keyword' else 'keywords'
                if targeting=='MANUAL' and not any(str(r['ad_group_id'])==gid and active(r) for r in entities[opposite]):
                    add('ads_'+entity+'_create',sub,name,group_ref)
                for row in entities[entity+'s']:
                    if str(row['campaign_id'])!=cid or str(row['ad_group_id'])!=gid or not active(row):
                        continue
                    eid=str(row[entity+'_id'])
                    title=row.get('keyword_text') or row.get('resolved_expression') or eid
                    add('ads_'+entity+'_state',dict(sub,entity_id=eid,scope=entity),name+' / '+str(title),
                        entity+':'+eid,[row['state'].upper()])
    return rows


def negatives(content, candidates):
    identity = content['identity']
    ids = sorted({r['subject']['campaign_id'] for r in candidates.values() if 'campaign_id' in r['subject']})
    rows = []
    if ids:
        with database.transaction() as cur:
            for table, fields, key in (('keywords','n.keyword_text,n.match_type','keyword_id'),
                                       ('targets','n.expression,n.resolved_expression','target_id')):
                cur.execute(f"""SELECT CAST(n.campaign_id AS CHAR) campaign_id,CAST(n.ad_group_id AS CHAR) ad_group_id,
                    {fields},n.state,n.synced_at FROM amazon_ads_negative_{table} n
                    JOIN amazon_ads_campaigns c ON c.campaign_id=n.campaign_id
                    WHERE c.shop_id=%s AND c.profile_id=%s AND n.campaign_id IN ({','.join(['%s']*len(ids))})
                    AND n.state<>'ARCHIVED' ORDER BY n.campaign_id,n.{key} LIMIT 10001""",
                    (identity['id'],identity['ads_profile_id'],*ids))
                rules=cur.fetchall()
                if len(rules)>10000:
                    raise DomainError(text('actions.too_many'),422)
                rows.extend(dict(r,synced_at=str(r['synced_at'])) for r in rules)
    return rows


def read(ctx, query):
    from services.ai.tools import data
    source=ctx.data
    if getattr(ctx,'archive_only',False) and 'ad_candidates' not in source:
        raise DomainError('原任务没有读取广告行动，无法按当前数据补造历史',422)
    if 'action_policy' not in source:
        source['action_policy']=policy.snapshot()
    if 'ad_candidates' not in source:
        actions=build(source['content'])
        source['ad_rules']=negatives(source['content'],actions)
        source['ad_candidates']=actions
    selected=visible(ctx,source['ad_candidates'])
    ref=query['ref']
    rows=[r for r in selected.values() if not ref or r['ref']==ref or r['subject'].get('campaign_id')==ref]
    rows.extend(r for r in source['ad_rules'] if ref in ('','negatives',r['campaign_id']))
    offset=query['offset']
    page=data.fit(rows[offset:offset+query['limit']],max(0,getattr(ctx,'output_budget',data.MAX_DATA_BYTES)-1500))
    more=offset+len(page)<len(rows)
    next_offset=offset+len(page)
    result=dict(rows=page,total=len(rows),has_more=more,next_offset=next_offset if more and page and next_offset<=10000 else None,
                status=('partial' if more else 'provided') if page else ('budget_exceeded' if more else 'empty'),
                revision=source['action_policy']['revision'],note=text('actions.manual'))
    if more and next_offset>10000:
        result['reason']=text('actions.filter')
    ctx.settings.update(r['ref'] for r in page if 'ref' in r)
    ctx.capture(result)
    return result


def resolve(candidate, after):
    kind, sub=candidate['kind'], candidate['subject']
    spec=ACTIONS[kind]

    def check(ok):
        if not ok:
            raise DomainError(text('actions.invalid'),422)

    check(isinstance(after,list) and len(after)==len(spec.parameters))
    check(all(isinstance(v,str) and len(v)<=128 and v==v.strip() and v.isprintable() for v in after))
    params=dict(zip(spec.parameters,after))
    for key,v in params.items():
        check(v or key in ('target','match'))
        if key in ('bid','budget'):
            check(re.fullmatch(r'[0-9]{1,5}(?:\.[0-9]{1,2})?',v) and (1 if key=='budget' else Decimal('0.02'))<=Decimal(v)<= (10000 if key=='budget' else 1000))
        if key=='strategy':
            check(v in STRATEGIES)
        if key=='state':
            check(v in ('ENABLED','PAUSED'))
        if key=='sku':
            check(v==sub['sku'])
    mode=params.get('mode')
    if mode:
        check(mode in ('AUTO','PRODUCTS','KEYWORDS'))
        if 'targeting_type' in sub:
            check((mode=='AUTO')==(sub['targeting_type']=='AUTO'))
        if mode=='AUTO':
            check(not params['match'] and not params['target'])
        if mode=='PRODUCTS':
            check(not params['match'])
    if 'asin' in params or mode=='PRODUCTS':
        check(re.fullmatch('[A-Z0-9]{10}',params.get('asin') or params.get('target','')))
    if 'keyword' in params or mode=='KEYWORDS':
        word=params.get('keyword') or params.get('target','')
        check(0<len(word)<=80 and len(word.split())<=(4 if kind=='ads_negative_phrase' else 10))
        if 'match' in params:
            check(params['match'] in ('EXACT','BROAD','PHRASE'))
    ref=candidate['ref']
    if spec.adapter in ('negative','create','job'):
        values=[params['campaign'] if 'campaign' in params else params['group']] if spec.adapter=='job' else [
            ' '.join(v.split()) for k,v in params.items() if k!='bid']
        ref+=':'+digest([v.casefold() for v in values])[:20]
    return dict(ref=ref,template_ref=candidate['ref'],adapter_version=1,params=params,
                label=spec.name+' · '+candidate['label'])


def check_combination(actions):
    """同组不能同时创建两种定向，也不能新增投放又在本组或上级否定同一对象。"""
    additions={}
    negatives=set()
    for action in actions:
        sub,p=action['subject'],action.get('params',{})
        kind=action['kind']
        value=' '.join((p.get('keyword') or p.get('asin') or '').casefold().split())
        if kind.startswith('ads_negative_'):
            negatives.add((sub['campaign_id'],sub.get('ad_group_id'),value))
        if kind in ('ads_keyword_create','ads_target_create'):
            group=(sub['campaign_id'],sub['ad_group_id'])
            if group in additions and additions[group][0]!=kind:
                raise DomainError(text('actions.conflict'),422)
            additions.setdefault(group,(kind,set()))[1].add(value)
    for (cid,gid),(_,values) in additions.items():
        if any((cid,gid,v) in negatives or (cid,None,v) in negatives for v in values):
            raise DomainError(text('actions.conflict'),422)
