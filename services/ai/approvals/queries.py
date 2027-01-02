"""跨商品审批只读查询。按方案批量读取结果与状态，原始事实包只在详情中加载。"""
from collections import defaultdict
from datetime import date, datetime, timedelta
import json

from services.ai import database
from services.ai.actions import policy, registry
from services.ai.conversations import personal_access, conversation_store
from services.ai.core.codec import digest
from services.ai.plans import platform_operations
from services.ai.tasks import schedule
from services.ai.workspace import access, products
from core.validation import DomainError
from services.permissions.shop_scope import resolve
from . import rules

STATES = ('pending','running','executed','rejected','invalid','exception','all')


def period(params, now):
    today = (now+timedelta(hours=8)).date()
    try:
        start = date.fromisoformat(params.get('from') or str(today-timedelta(days=6)))
        end = date.fromisoformat(params.get('to') or str(today))
    except (ValueError,TypeError):
        raise DomainError('请选择有效日期') from None
    if not 0 <= (end-start).days < 31:
        raise DomainError('每次最多查询31天')
    return [datetime.combine(day,datetime.min.time())-timedelta(hours=8)
            for day in (start,end+timedelta(days=1),today)]


def candidates(cur, actor, codes, begin, end, now, badge):
    shops = resolve(cur,actor)
    sources=[]
    args=[]
    if 'ai_chat:use' in codes:
        where,values=personal_access.scope_filter(actor,codes,scope=shops)
        valid,scope=access.predicate(actor,codes,scope=shops)
        sources.append("""(t.task_type='chat' AND t.chat_mode='proposal' AND t.id=p.task_id
            AND t.actor_id=c.owner_user_id AND """+where+' AND '+valid+')')
        args.extend([*values,*scope])
    if 'ai_operations:manage' in codes:
        sources.append("""(t.task_type='daily' AND c.owner_user_id IS NULL AND p.task_id IS NULL
            AND LOCATE('"approval"',p.result_json)>0 AND LOCATE('"confirm"',p.result_json)>0
            AND r.plan_id=p.id AND r.managed_id=m.id AND r.executor_user_id=m.executor_user_id
            AND r.status IN ('completed','partial'))""")
    if not sources:
        return
    # 额外覆盖最近24小时以计算角标及同对象新建议，不受页面日期、搜索词影响。
    window='p.completed_at>%s'
    args.append(now-timedelta(hours=rules.TTL_HOURS))
    if not badge:
        window+=' OR (p.completed_at>=%s AND p.completed_at<%s) OR p.id IN (SELECT ex.plan_id FROM ai_executions ex WHERE ex.verified_at>=%s)'
        args.extend([begin,end,period({},now)[2]])
    sql="""SELECT p.id plan_id,p.created_at,p.completed_at,p.result_json,p.result_hash,p.asin,
        p.shop_id,p.marketplace_id,s.shop_name,s.credential_group_id,s.region,s.ads_profile_id,
        t.id task_id,t.task_type,t.conversation_id,t.product_scope,t.scope_key,c.state,
        l.sku,m.enabled,m.current_conversation_id,m.id managed_id,
        (SELECT MIN(pr.product_name) FROM product_sales pr WHERE pr.shop_id=l.shop_id AND pr.listing_id=l.id AND pr.seller_sku=l.sku COLLATE utf8mb4_bin) product_name,
        EXISTS(SELECT 1 FROM ai_operation_daily_runs n WHERE n.managed_id=m.id
               AND n.plan_id>p.id AND n.status IN ('completed','partial','executing')) newer_daily
        FROM ai_plans p JOIN ai_tasks t ON t.plan_id=p.id AND t.status='completed' AND t.task_type IN ('chat','daily')
        JOIN ai_conversations c ON c.id=t.conversation_id AND c.scope_key=t.scope_key
        JOIN amazon_listings l ON l.shop_id=p.shop_id AND l.asin=BINARY p.asin
          AND BINARY l.marketplace_id=BINARY p.marketplace_id
        JOIN amazon_shops s ON s.id=p.shop_id AND s.status=1 AND BINARY s.marketplace_id=BINARY p.marketplace_id
        LEFT JOIN ai_operation_managed_asins m ON m.id=t.managed_id AND m.shop_id=p.shop_id
          AND BINARY m.asin=BINARY p.asin AND BINARY m.marketplace_id=BINARY p.marketplace_id
        LEFT JOIN ai_operation_daily_runs r ON r.id=t.run_id
        WHERE """+shops.condition('p.shop_id')+""" AND p.status='ready'  AND p.runtime_mode='real' AND """+products.VALID+"""
        AND ("""+' OR '.join(sources)+""") AND ("""+window+""")
        AND NOT EXISTS (SELECT 1 FROM amazon_listings other WHERE other.shop_id=l.shop_id AND other.asin=BINARY l.asin
              AND BINARY other.marketplace_id=BINARY l.marketplace_id
              AND other.id<>l.id AND other.is_deleted=0 AND COALESCE(LOWER(other.parentage_level),'')<>'parent')
        AND p.id<%s ORDER BY p.id DESC LIMIT 300"""
    last=2**63-1
    while True:
        cur.execute(sql,(*args,last))
        rows=cur.fetchall()
        if not rows:
            break
        last=rows[-1]['plan_id']
        blocked=personal_access.invalid_accounts(cur,list({r['conversation_id'] for r in rows if r['task_type']=='chat'}))
        batch=[]
        for row in rows:
            daily=row['task_type']=='daily'
            row['id']=row['shop_id']
            scope=conversation_store.scope(row)[1]
            if row['conversation_id'] in blocked or scope!=(row['scope_key'] if daily else row['product_scope']):
                continue
            result=json.loads(row.pop('result_json'))
            if not result or digest(result)!=row['result_hash']:
                continue
            row.update(daily=daily,scope=scope,actions=result['actions'])
            batch.append(row)
        if batch:
            yield batch
        if len(rows)<300:
            break


def outcomes(cur, batch, now):
    ids=[r['plan_id'] for r in batch]
    marks=','.join(['%s']*len(ids))
    cur.execute("""SELECT c.plan_id,c.action_ids_json,c.decision,t.status FROM ai_confirmations c
        LEFT JOIN ai_tasks t ON t.id=c.task_id WHERE c.plan_id IN ("""+marks+') ORDER BY c.id',ids)
    statuses={}
    for row in cur.fetchall():
        for aid in json.loads(row['action_ids_json']):
            statuses.setdefault((row['plan_id'],aid),'rejected' if row['decision']=='reject' else
                                'running' if row['status'] in ('queued','running') else 'exception')
    cur.execute('SELECT plan_id,action_id,status,verified_at FROM ai_executions WHERE plan_id IN ('+marks+')',ids)
    verified={}
    for row in cur.fetchall():
        key=(row['plan_id'],row['action_id'])
        state=row['status']
        if state=='confirmed':
            statuses[key]='executed'
            verified[key]=row['verified_at']
        elif state in ('preparing','submitting','submitted','pending'):
            statuses[key]='running'
        else:
            statuses[key]='exception'
    keys={platform_operations.resource_key(r,a['ref']) for r in batch
          if r['completed_at']>now-timedelta(hours=rules.TTL_HOURS) for a in r['actions']}
    conflicts=defaultdict(list)
    if keys:
        cur.execute("""SELECT resource_key,plan_id,created_at FROM ai_executions
            WHERE created_at>=%s AND status NOT IN ('not_sent','conflict','rejected')
            AND resource_key IN ("""+','.join(['%s']*len(keys))+')',(min(r['created_at'] for r in batch),*keys))
        for row in cur.fetchall():
            conflicts[row['resource_key']].append(row)
    return statuses,verified,conflicts


def summarize(row, statuses, verified, conflicts, newer, policies, codes, now):
    daily=row['daily']
    pid=row['plan_id']
    age=rules.timing(row['completed_at'],now)
    invalid=age['freshness']=='expired' or row['state']!='active'
    if daily:
        invalid=invalid or not row['enabled'] or row['current_conversation_id']!=row['conversation_id'] or row['newer_daily']
    items=[]
    for action in row['actions']:
        ref=action['ref']
        replaced=not daily and (row['scope'],ref) in newer
        if not daily and age['freshness']!='expired':
            newer.add((row['scope'],ref))
        if action['mode']!='change' or (daily and action.get('approval')!='confirm'):
            continue
        key=(pid,action['action_id'])
        status=statuses.get(key)
        if not status:
            conflict=any(e['plan_id']!=pid and e['created_at']>=row['created_at']
                         for e in conflicts[platform_operations.resource_key(row,ref)])
            why=rules.invalid(action,policies,daily,codes if rules.can_approve(codes,daily) else None,
                              invalid,replaced,conflict)
            status='invalid' if why else 'pending'
        kind=action['kind']
        risk=registry.ACTIONS[kind].risk if kind in registry.ACTIONS else '高'
        allowed=status=='pending' and rules.can_approve(codes,daily)
        items.append({'action_id':action['action_id'],'label':action['label'],'kind':kind,'risk':risk,
                      'status':status,'can_confirm':allowed,'verified_at':verified.get(key),
                      'bulk_safe':allowed and age['freshness']=='fresh' and risk!='高'})
    return {**age,'plan_id':str(pid),'plan_hash':row['result_hash'],'actions':items,
            'source':'daily' if daily else 'personal','completed_at':row['completed_at'],
            'shop_id':str(row['shop_id']),'shop_name':row['shop_name'],'asin':row['asin'],
            'sku':row['sku'],'name':row['product_name'] or row['sku']}


def listing(actor, params, badge=False):
    codes=access.authorize(actor,'ai_approvals:view')
    now=schedule.clock().replace(tzinfo=None)
    begin,end,today=period(params,now)
    status=params.get('status','pending')
    try:
        page=int(params.get('page',1))
        size=int(params.get('size',20))
        if page<1 or size not in (10,20,50) or status not in STATES:
            raise ValueError
    except (TypeError,ValueError):
        raise DomainError('分页或状态无效') from None
    keyword=params.get('q','').strip().casefold()
    stats=dict(pending=0,stale=0,executed=0,exception=0)
    found=[]
    shops={}
    newer=set()
    with database.transaction() as cur:
        policies=policy.current(cur)['rules']
        # 导航只扫描有效期，页面同时汇总所选区间内的异常和今日回读。
        for batch in candidates(cur,actor,codes,begin,end,now,badge):
            states,verified,conflicts=outcomes(cur,batch,now)
            for row in batch:
                plan=summarize(row,states,verified,conflicts,newer,policies,codes,now)
                actions=plan['actions']
                if not actions:
                    continue
                if any(a['can_confirm'] for a in actions):
                    stats['pending']+=1
                    stats['stale']+=int(plan['freshness']!='fresh')
                if badge:
                    continue
                shops[plan['shop_id']]=plan['shop_name']
                stats['executed']+=int(any(a['verified_at'] and a['verified_at']>=today for a in actions))
                stats['exception']+=int(any(a['status']=='exception' for a in actions) and begin<=row['completed_at']<end)
                only_today=params.get('today')=='1'
                if not only_today and not begin<=row['completed_at']<end:
                    continue
                if any(params.get(k) and plan[k]!=params[k] for k in ('shop_id','source')):
                    continue
                if keyword and not any(keyword in plan[k].casefold() for k in ('name','sku','asin','plan_id')):
                    continue
                if params.get('stale')=='1' and plan['freshness']!='stale' and plan['freshness']!='old':
                    continue
                matches=[a for a in actions if (status=='all' or a['status']==status)
                         and (not only_today or (a['verified_at'] and a['verified_at']>=today))
                         and all(not params.get(k) or params[k]==a[k] for k in ('risk','kind'))]
                if matches:
                    plan['matched_ids']=[a['action_id'] for a in matches]
                    found.append(plan)
    if badge:
        return {'pending':stats['pending']}
    found.sort(key=lambda p:(p['completed_at'],int(p['plan_id'])),reverse=params.get('sort')!='asc')
    return {'stats':stats,'shops':shops,'total':len(found),'items':found[(page-1)*size:page*size],
            'kinds':{key:spec.name for key,spec in registry.ACTIONS.items()},
            'can_approve':rules.REQUIRED<=codes,'now':now}
