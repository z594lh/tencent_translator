"""平台历史事件类别、规范化与本地证据匹配。"""
from services.advertising.history import repository as repo
from services.advertising import scope as identities


HistoryError = repo.HistoryError
KINDS = ('CAMPAIGN', 'AD_GROUP', 'AD', 'KEYWORD', 'NEGATIVE_KEYWORD', 'PRODUCT_TARGETING', 'THEME')


def event_filter(ctx, kind):
    """始终指定实体或父级，不允许单独以整个广告账户查询。"""
    scope = ctx['scope']
    if scope not in ('campaign','group') or not ctx['campaign_id'] or (scope == 'group') != bool(ctx['ad_group_id']):
        raise HistoryError('请选择广告活动或广告组')
    if kind not in KINDS or (scope == 'group' and kind == 'CAMPAIGN'):
        raise HistoryError('请选择当前范围可补查的历史类型')
    if (scope, kind) in (('campaign','CAMPAIGN'), ('group','AD_GROUP')):
        return {'eventTypeIds': [str(ctx['ad_group_id'] or ctx['campaign_id'])],
                'parents': [{'useProfileIdAdvertiser': True}]}
    parent = {'campaignId': str(ctx['campaign_id'])}
    if scope == 'group':
        parent['adGroupId'] = str(ctx['ad_group_id'])
    return {'parents': [parent]}


def normalize_event(c, ctx, raw, lo, hi):
    if not isinstance(raw, dict) or raw.get('entityType') not in KINDS or not isinstance(raw.get('changeType'), str):
        raise HistoryError('平台事件类型或结构异常，本次未保存', 502)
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
