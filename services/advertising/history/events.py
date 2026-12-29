"""平台历史事件类别、规范化与本地证据匹配。"""
from services.advertising.history import repository as repo
from services.advertising import scope as identities


HistoryError = repo.HistoryError
KINDS = ('CAMPAIGN', 'AD_GROUP', 'AD', 'KEYWORD', 'NEGATIVE_KEYWORD', 'PRODUCT_TARGETING', 'THEME')


def event_types(ctx):
    result = {}
    for kind in KINDS:
        if ctx['scope'] == 'group' and kind == 'CAMPAIGN':
            continue
        if ctx['scope'] == 'shop':
            spec = {'parents': [{'useProfileIdAdvertiser': True}]}
        elif (ctx['scope'], kind) in (('campaign', 'CAMPAIGN'), ('group', 'AD_GROUP')):
            spec = {'eventTypeIds': [repo.scope_key(ctx)], 'parents': [{'useProfileIdAdvertiser': True}]}
        else:
            parent = {'campaignId': str(ctx['campaign_id'])}
            if ctx['ad_group_id']:
                parent['adGroupId'] = str(ctx['ad_group_id'])
            spec = {'parents': [parent]}
        result[kind] = spec
    return result


def normalize_event(c, ctx, raw, lo, hi):
    if not isinstance(raw, dict) or raw.get('entityType') not in KINDS or not isinstance(raw.get('changeType'), str):
        raise HistoryError('平台事件类型或结构异常，未推进采集进度', 502)
    timestamp = raw.get('timestamp')
    if isinstance(timestamp, bool) or not isinstance(timestamp, int) or not lo <= timestamp <= hi:
        raise HistoryError('平台历史时间超出请求范围', 502)
    kind = raw['entityType']
    eid = str(identities.positive_id(raw.get('entityId'), '平台实体ID'))
    metadata = raw.get('metadata') or {}
    if not isinstance(metadata, dict):
        raise HistoryError('平台历史上下文无效', 502)
    known = repo.entity(c, ctx, kind, eid)
    if not known and kind == 'PRODUCT_TARGETING':
        known = repo.entity(c, ctx, 'NEGATIVE_PRODUCT_TARGETING', eid)
        if known:
            kind = 'NEGATIVE_PRODUCT_TARGETING'
    campaign = str(known['campaign_id']) if known else (str(metadata['campaignId']) if metadata.get('campaignId') else None)
    # 活动级否定词的历史响应可能带平台内部广告组ID；实体表已确认NULL时不能回退该元数据。
    group = (str(known['ad_group_id']) if known.get('ad_group_id') else None) if known else (
        str(metadata['adGroupId']) if metadata.get('adGroupId') else None)
    if kind == 'CAMPAIGN': campaign = eid
    if kind == 'AD_GROUP': group = eid
    if known:
        for field, expected in [('campaignId', campaign), ('adGroupId', group)]:
            if metadata.get(field) and expected and str(metadata[field]) != expected:
                raise HistoryError('平台事件与实体归属冲突，未覆盖历史', 502)
    if ctx['scope'] != 'shop':
        if campaign and campaign != str(ctx['campaign_id']):
            raise HistoryError('平台返回其他活动历史，未混入当前范围', 502)
        campaign = str(ctx['campaign_id'])
        if ctx['scope'] == 'group':
            if kind == 'CAMPAIGN' or (known and kind in ('NEGATIVE_KEYWORD', 'NEGATIVE_PRODUCT_TARGETING') and not group) or (group and group != str(ctx['ad_group_id'])):
                raise HistoryError('平台返回其他组历史，未混入当前范围', 502)
            group = str(ctx['ad_group_id'])
    name = (known or {}).get('entity_name') or metadata.get('keyword') or metadata.get('targetingExpression') or metadata.get('predefinedTarget') or metadata.get('theme') or eid
    fingerprint = repo.digest({k: raw.get(k) for k in
                               ('entityType', 'entityId', 'changeType', 'previousValue', 'newValue', 'timestamp', 'metadata')})
    return {'entity_type': kind, 'entity_id': eid, 'campaign_id': campaign, 'ad_group_id': group,
            'entity_name': str(name)[:600], 'change_type': raw['changeType'], 'timestamp': timestamp,
            'previous_value': None if raw.get('previousValue') == 'null' else raw.get('previousValue'),
            'new_value': None if raw.get('newValue') == 'null' else raw.get('newValue'),
            'metadata': metadata, 'raw': raw, 'fingerprint': fingerprint}


def _root(ctx):
    return {**ctx, 'scope': 'shop', 'campaign_id': None, 'ad_group_id': None}


def reconcile_saved(c, ctx):
    """只用本地已有证据补关联，冷却/过期窗口不应阻止已到达的历史补全。"""
    where = ''
    args = [ctx['region'], ctx['profile_id']]
    if ctx['scope'] != 'shop':
        where += ' AND p.campaign_id=%s'
        args.append(str(ctx['campaign_id']))
    if ctx['scope'] == 'group':
        where += ' AND p.ad_group_id=%s'
        args.append(str(ctx['ad_group_id']))
    # 只重读有未关联ERP候选的事件，不扫描/改写所有平台历史。
    c.execute('''SELECT p.platform_event FROM amazon_ads_history p
                 WHERE p.region=%s AND p.profile_id=%s AND p.source='PLATFORM'
                 AND p.merged_into_id IS NULL AND p.platform_event IS NOT NULL
                 AND EXISTS (SELECT 1 FROM amazon_ads_history e
                   WHERE e.region=p.region AND e.profile_id=p.profile_id AND e.entity_type=p.entity_type
                   AND e.entity_id=p.entity_id AND e.change_type=p.change_type AND e.source='ERP'
                   AND e.write_status='accepted' AND e.platform_time_ms IS NULL AND e.merged_into_id IS NULL
                   AND e.local_started_ms BETWEEN p.platform_time_ms-300000 AND p.platform_time_ms+300000)
                 '''+where+' ORDER BY p.id', args)
    events = c.fetchall()
    merged = 0
    for row in events:
        # 与采集相同的身份、父级及双向唯一校验；不绕过原匹配规则。
        raw = repo.loads(row['platform_event'])
        event = normalize_event(c, _root(ctx), raw, 0, repo.now_ms()+1000)
        merged += repo.save_event(c, ctx, event, allow_merge=True)
    return merged
