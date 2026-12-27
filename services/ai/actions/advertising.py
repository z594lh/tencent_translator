"""广告行动适配器。实时检查父子关系、商品范围和重复项，写后只读核对。"""
from uuid import uuid4
from services import ads_creation_service as creation, ads_creation_validation as validation
from services import ads_negative_service as negatives, operation_identity
from services.listing_performance.common import DomainError
from .registry import ACTIONS
from .candidates import resolve

RESOURCES = {
    'ads_campaign_state':'campaign','ads_strategy_update':'campaign','ads_group_state':'group',
    'ads_keyword_state':'keywords','ads_target_state':'targets','ads_product_create':'ads',
    'ads_keyword_create':'keywords','ads_target_create':'targets','ads_negative_product':'negative_products',
    'ads_negative_exact':'negative_keywords','ads_negative_phrase':'negative_keywords',
}
UPDATES={'campaign':'update_campaign','group':'update_ad_group','keywords':'update_keyword','targets':'update_target'}


def require(ok, message='广告对象、状态或所属范围发生变化'):
    if not ok:
        raise DomainError(message,409)


def one(rows,key,value):
    selected=[r for r in rows if str(r.get(key))==str(value)]
    require(len(selected)==1 and selected[0].get('state') in ('PAUSED','ENABLED'))
    return selected[0]


def read(identity, action):
    sub, kind, params=action['subject'],action['kind'],action['params']
    require(identity['skus']==[sub['sku']] and identity['currency']=='USD')
    acct=validation.account(identity['id'])
    for key in ('region','credential_group_id','marketplace_id','profile_id'):
        require(str(acct[key])==str(identity['ads_profile_id' if key=='profile_id' else key]))
    client=validation.client_for(acct)
    cid,gid=sub.get('campaign_id'),sub.get('ad_group_id')
    current=dict(client=client,acct=acct,value=None,source='Amazon Ads 实时核对')
    if not cid:
        require(kind=='ads_campaign_create')
        rows=validation.pages(client.list_sp_campaigns,'campaigns')
        require(not any(r['name'].casefold()==params['campaign'].casefold() for r in rows),'已存在同名活动')
        return current
    campaign=one(validation.pages(client.list_sp_campaigns,'campaigns',campaign_id=cid),'campaignId',cid)
    require(campaign['targetingType']==sub['targeting_type'])
    current['campaign']=campaign
    ads=validation.pages(client.list_product_ads,'productAds',campaign_id=cid,state_filter=['ENABLED','PAUSED'])
    require(ads and all(str(r['campaignId'])==cid and r.get('sku')==sub['sku'] and
                        r.get('asin')==identity['asin'] and r.get('adGroupId') for r in ads),
            '活动含其他商品或无法核实商品，停止操作')
    if kind=='ads_group_create':
        rows=validation.pages(client.list_ad_groups,'adGroups',campaign_id=cid)
        require(not any(r['name'].casefold()==params['group'].casefold() for r in rows),'已存在同名广告组')
        return current
    if gid:
        group=one(validation.pages(client.list_ad_groups,'adGroups',campaign_id=cid,ad_group_id=gid),'adGroupId',gid)
        require(str(group['campaignId'])==cid)
        if kind!='ads_product_create':
            require(any(str(r['adGroupId'])==gid for r in ads))
    family=RESOURCES[kind]
    job=dict(campaign_id=cid,ad_group_id=gid,request_json={'negative_scope':sub['scope']})
    current.update(job=job,family=family)
    if family in ('campaign','group'):
        rows=[campaign if family=='campaign' else group]
    else:
        rows=creation._read(client,job,family)
        for row in rows:
            creation._owner(job,family,row)
    current['rows']=rows
    if ACTIONS[kind].adapter in ('state','strategy'):
        eid=sub.get('entity_id') or gid or cid
        row=one(rows,creation.RESOURCES[family][2],eid)
        current.update(row=row,eid=eid,value=[row['dynamicBidding']['strategy'] if kind=='ads_strategy_update' else row['state']])
    if family in ('keywords','targets') and kind.endswith('_create'):
        other='keywords' if family=='targets' else 'targets'
        require(not any(r['state']!='ARCHIVED' for r in creation._read(client,job,other)),'同组存在另一种定向方式')
    return current


def job_body(identity, sub, params):
    mode=params['mode']
    if mode=='AUTO':
        targets=[dict(type=t,state='ENABLED',bid=params['bid']) for t in validation.AUTO_TYPES]
    elif mode=='KEYWORDS':
        targets=[dict(keywordText=params['target'],matchType=params['match'],bid=params['bid'])]
    else:
        targets=[dict(asin=params['target'],bid=params['bid'])]
    body=dict(shop_id=identity['id'],submission_id=str(uuid4()),group_name=params['group'],
              default_bid=params['bid'],products=[dict(sku=sub['sku'],asin=identity['asin'])],
              mode=mode,targeting_type='AUTO' if mode=='AUTO' else 'MANUAL',launch=False,targets=targets)
    if 'campaign' in params:
        body['campaign']=dict(name=params['campaign'],budget=params['budget'],strategy='LEGACY_FOR_SALES')
    else:
        body['campaign_id']=sub['campaign_id']
    return body


def same(row,item):
    if 'keywordText' in item:
        normalize=lambda word:' '.join(word.casefold().split())
        return normalize(row['keywordText'])==normalize(item['keywordText']) and row['matchType']==item['matchType']
    if 'sku' in item:
        return row.get('sku')==item['sku']
    return any(x.get('type')=='ASIN_SAME_AS' and x.get('value')==item['expression'][0]['value'] for x in row['expression'])


def prepare(identity,action,current):
    kind,sub,p=action['kind'],action['subject'],action['params']
    adapter=ACTIONS[kind].adapter
    checked=resolve(dict(action,ref=action['template_ref']),action['after'])
    require(checked['params']==p and checked['ref']==action['ref'] and current['value']==action['before'])
    if adapter=='job':
        body=job_body(identity,sub,p)
        meta=validation.metadata(identity['id'],body.get('campaign_id'))
        require(meta['currency']=='USD','广告账户币种不符')
        validation.normalize(body,meta)
        return dict(body=body,operator_id=operation_identity.metadata()['initiated_by']['id'])
    if adapter=='state':
        return dict(item={'state':p['state']})
    if adapter=='strategy':
        bidding=current['campaign']['dynamicBidding']
        require(set(bidding)<={'strategy','placementBidding'} and isinstance(bidding.get('placementBidding',[]),list))
        return dict(item={'bidding':dict(bidding,strategy=p['strategy'])})
    item=dict(campaignId=sub['campaign_id'],state='ENABLED')
    if sub.get('ad_group_id'):
        item['adGroupId']=sub['ad_group_id']
    if 'keyword' in p:
        item.update(keywordText=p['keyword'],matchType=p.get('match') or kind[4:].upper())
    elif 'asin' in p:
        item.update(expression=[dict(type='ASIN_SAME_AS',value=p['asin'])])
        if adapter=='create':
            item['expressionType']='MANUAL'
    else:
        item['sku']=sub['sku']
    if 'bid' in p:
        item['bid']=float(p['bid'])
    if adapter=='negative':
        ctx=negatives.context(identity['id'],sub['campaign_id'],sub.get('ad_group_id'),sub['scope'])
        item=negatives.prepare_items('keywords' if 'keyword' in p else 'targets',ctx,[item])[0]
    require(not any(r['state']!='ARCHIVED' and same(r,item) for r in current['rows']),'相同投放或否定已存在，不重复创建')
    return dict(item=item)


def submit(identity,action,current,prepared,authorize):
    kind=action['kind']
    adapter=ACTIONS[kind].adapter
    client=current['client']
    if adapter=='job':
        body,actor=prepared['body'],prepared['operator_id']
        job=creation.start(body,actor)
        if str(job['id'])!=body['submission_id']:
            return dict(accepted=False,not_sent=True,job_id=job['id'],message='近期已有相同创建任务，未重复提交')
        configuration=job['configuration']
        for _ in range(len(job['steps'])):
            if job['status']!='ready':
                break
            authorize()
            saved,acct=creation.load(job['id'],identity['id'],actor)
            require(all(str(acct[key])==str(current['acct'][key]) for key in
                        ('profile_id','region','marketplace_id','credential_group_id','seller_id')))
            require(saved['request_json']==configuration and not saved['request_json']['launch'])
            if kind=='ads_group_create' and job.get('ad_group_id'):
                group=one(validation.pages(client.list_ad_groups,'adGroups',campaign_id=job['campaign_id'],
                          ad_group_id=job['ad_group_id']),'adGroupId',job['ad_group_id'])
                require(group['state']=='PAUSED' and str(group['campaignId'])==str(job['campaign_id']))
            job=creation.run(job['id'],identity['id'],actor)
        return dict(accepted=True if job['status']=='complete' else None,job_id=job['id'],
                    message='广告创建任务 '+str(job['id'])+' · '+job['status']+'，请按原任务核对，勿重复创建')
    family,item=current['family'],prepared['item']
    _,key,id_key,method=creation.RESOURCES[family]
    if adapter=='negative':
        level=action['subject']['scope']=='campaign'
        resource='keywords' if family=='negative_keywords' else 'targets'
        response=getattr(client,method)([item],campaign_level=level)
        ok,errors=negatives.parse_result(response,resource,level,[item])
        eid=ok[0][1][id_key] if len(ok)==1 and not errors else None
        key=negatives._key(resource,level)
    else:
        if adapter=='create':
            response=getattr(client,method)([item])
        else:
            response=getattr(client,UPDATES[family])(current['eid'],item)
        block=response[key]
        success=block.get('success',[])
        eid=None
        if len(success)==1 and not block.get('error') and type(success[0].get('index'))==int and success[0]['index']==0:
            raw=success[0].get(id_key)
            if raw and str(raw).isdigit() and str(raw)==str(current.get('eid',raw)):
                eid=str(raw)
    block=response[key]
    rejected=not block.get('success') and len(block.get('error',[]))==1 and block['error'][0].get('index')==0
    return dict(accepted=True if eid else False if rejected else None,entity_id=eid,
                message='广告提交已受理，等待核对' if eid else '广告提交未确认，请核对原回执，勿重发')


def verify(identity, action, prepared, receipt):
    kind=action['kind']
    warnings=[]
    if ACTIONS[kind].adapter=='job':
        body=prepared['body']
        job,acct=creation.load(body['submission_id'],identity['id'],prepared['operator_id'])
        created='group' if body.get('campaign_id') else 'campaign'
        eid=job['ad_group_id'] if created=='group' else job['campaign_id']
        require(eid,'任务没有返回创建编号，需核实原创建记录')
        rows=creation._read(validation.client_for(acct),job,created)
        row=one(rows,creation.RESOURCES[created][2],eid)
        creation._owner(job,created,row)
        matched=job['status']=='complete' and row['state']=='PAUSED' and str(job['id'])==body['submission_id']
        value=dict(job_id=job['id'],campaign_id=job['campaign_id'],ad_group_id=job['ad_group_id'],status=job['status'])
    else:
        current=read(identity,action)
        family=current['family']
        eid=receipt.get('entity_id') or current.get('eid')
        expected=prepared['item']
        rows=[r for r in current['rows'] if eid and str(r.get(creation.RESOURCES[family][2]))==str(eid)]
        matched=len(rows)==1 and creation._equal(expected,rows[0])
        if matched and 'bidding' in expected:
            matched=rows[0]['dynamicBidding']==expected['bidding']
        if matched and family=='ads':
            matched=rows[0].get('asin')==identity['asin']
        value=action['after'] if matched else current['value']
        if matched:
            try:
                creation._cache(current['job'],current['acct'],family,rows)
            except Exception:
                warnings.append('平台已核对，本地缓存等待同步')
    return dict(matched=matched,value=value,state='attributes_confirmed' if matched else 'pending',
                source='Amazon Ads 实时核对',issues=[],warnings=warnings,
                message='平台回读一致' if matched else '创建或调整尚未核实，请只读核对，勿重复提交')
