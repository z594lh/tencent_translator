"""统一历史：页面仅读本地，平台采集按范围、可续传且不覆盖ERP原始证据。"""
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo


from services.advertising.history import repository as repo
from services.advertising import display as ads_display
from services.advertising import scope as identities

HistoryError = repo.HistoryError
DISPLAY_TZ = timezone(timedelta(hours=8))
QUERY_TIMEZONES = ('Asia/Shanghai', 'America/Los_Angeles', 'UTC')
FILTERS = {'BUDGET_AMOUNT', 'IN_BUDGET', 'STATUS', 'NAME', 'START_DATE', 'END_DATE',
           'PLACEMENT_GROUP', 'SMART_BIDDING_STRATEGY', 'DEFAULT_BID_AMOUNT', 'BID_AMOUNT', 'CREATED'}
CATEGORIES = {
    'settings': ('CAMPAIGN', 'AD_GROUP'),
    'targeting': ('KEYWORD', 'PRODUCT_TARGETING', 'THEME'),
    'negative': ('NEGATIVE_KEYWORD', 'NEGATIVE_PRODUCT_TARGETING'),
    'ad': ('AD',),
}


def context(params, allow_shop=False):
    acct = repo.account(params.get('shop_id'))
    scope = params.get('scope') or ('group' if params.get('ad_group_id') else 'campaign')
    if scope == 'shop' and allow_shop:
        if params.get('campaign_id') or params.get('ad_group_id'):
            raise HistoryError('店铺级历史不能指定活动或组')
        return {**acct, 'scope': 'shop', 'campaign_id': None, 'ad_group_id': None}
    try:
        identity = identities.context(acct['shop_id'], params.get('campaign_id'), params.get('ad_group_id'), scope)
    except identities.NegativeError as exc:
        raise HistoryError(str(exc), exc.code) from None
    return {**acct, **{k: identity[k] for k in ('scope', 'campaign_id', 'ad_group_id')}}


def _integer(value, label):
    if isinstance(value, bool) or not re.fullmatch(r'[0-9]{1,16}', str(value)):
        raise HistoryError(f'{label} 无效')
    return int(value)


def _date(value, label, display_tz=DISPLAY_TZ):
    try:
        if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', str(value)):
            raise ValueError()
        return datetime.strptime(value, '%Y-%m-%d').replace(tzinfo=display_tz)
    except (ValueError, TypeError):
        raise HistoryError(f'{label} 须为有效YYYY-MM-DD日期') from None


def query(params, now=None):
    ctx = context(params)
    tz_name = params.get('timezone') or 'Asia/Shanghai'
    if tz_name not in QUERY_TIMEZONES:
        raise HistoryError('历史时区无效')
    display_tz = ZoneInfo(tz_name)
    today = (now or datetime.now(timezone.utc)).astimezone(display_tz).replace(hour=0, minute=0, second=0, microsecond=0)
    start = _date(params.get('start_date') or (today - timedelta(days=89)).strftime('%Y-%m-%d'), '开始日期', display_tz)
    end = _date(params.get('end_date') or today.strftime('%Y-%m-%d'), '结束日期', display_tz)
    if start > end or end > today:
        raise HistoryError('日期范围无效，结束日期不能晚于今天')
    page = _integer(params.get('page', 1), '页码')
    size = _integer(params.get('page_size', 50), '每页条数')
    if size not in (20, 50, 100, 200) or not 1 <= page <= 100000:
        raise HistoryError('分页范围无效')
    where = ['region=%s', 'profile_id=%s', 'campaign_id=%s', 'merged_into_id IS NULL', 'event_time_ms BETWEEN %s AND %s']
    args = [ctx['region'], ctx['profile_id'], str(ctx['campaign_id']), int(start.timestamp()*1000),
            int((end + timedelta(days=1)).timestamp()*1000)-1]
    if ctx['scope'] == 'group':
        where.append('ad_group_id=%s'); args.append(str(ctx['ad_group_id']))
    # 活动历史的后台口径不包含广告组内事件，但包含活动级否定投放。
    # 旧接口显式 include_children 的行为保持，新页面使用 view 消除歧义。
    view = params.get('view') or ('all' if params.get('include_children') == '1' else
                                  'entity' if params.get('include_children') == '0' else 'console')
    if view not in ('console', 'all', 'entity'):
        raise HistoryError('历史范围无效')
    if view == 'entity':
        where.append('entity_type=%s'); args.append('AD_GROUP' if ctx['scope'] == 'group' else 'CAMPAIGN')
    elif view == 'console' and ctx['scope'] == 'campaign':
        where.append("(entity_type='CAMPAIGN' OR (entity_type IN ('NEGATIVE_KEYWORD','NEGATIVE_PRODUCT_TARGETING') "
                     "AND (ad_group_id IS NULL OR ad_group_id='' OR ad_group_id='0')))")
    category = params.get('category')
    if category:
        if category not in CATEGORIES:
            raise HistoryError('历史类别无效')
        kinds = CATEGORIES[category]
        where.append('entity_type IN ('+','.join(['%s']*len(kinds))+')'); args.extend(kinds)
    for key, values in [('source', ('ERP', 'PLATFORM')), ('sync_status', ('pending', 'synced', 'failed'))]:
        value = params.get(key)
        if value:
            if value not in values:
                raise HistoryError('历史筛选值无效')
            where.append(key+'=%s'); args.append(value)
    change = params.get('change_type')
    if change:
        if change not in FILTERS:
            raise HistoryError('更改类型无效')
        where.append('change_type=%s'); args.append(change)
    with repo.transaction() as c:
        c.execute('SELECT COUNT(*) AS n FROM amazon_ads_history WHERE '+' AND '.join(where), args)
        total = c.fetchone()['n']
        c.execute('SELECT * FROM amazon_ads_history WHERE '+' AND '.join(where)+
                  ' ORDER BY event_time_ms DESC,id DESC LIMIT %s OFFSET %s', args+[size, (page-1)*size])
        rows = c.fetchall()
        c.execute('SELECT * FROM amazon_ads_history_sync WHERE region=%s AND profile_id=%s AND '
                  "((scope=%s AND scope_id=%s) OR scope='shop')", (ctx['region'], ctx['profile_id'], ctx['scope'], repo.scope_key(ctx)))
        states = c.fetchall()
        from services.advertising.history.jobs import projection
        collection = projection(c, ctx, repo.now_ms())
    output = []
    for row in rows:
        output.append({
            'id': str(row['id']), 'entityType': row['entity_type'], 'entityId': row['entity_id'],
            'campaignId': row['campaign_id'], 'adGroupId': row['ad_group_id'],
            'entityName': row['entity_name'], 'changeType': row['change_type'],
            'previousValue': repo.loads(row['previous_value']), 'newValue': repo.loads(row['new_value']),
            'timestamp': row['event_time_ms'], 'metadata': repo.loads(row['metadata']) or {},
            'source': row['source'], 'sync_status': row['sync_status'], 'write_status': row['write_status'],
            'operator_name': row['operator_name'], 'local_started_ms': row['local_started_ms'],
            'platform_time_ms': row['platform_time_ms'], 'match_method': row['match_method'],
            'error_message': row['error_message'], 'local_before': repo.loads(row['local_before']),
            'local_after': repo.loads(row['local_after']), 'audit_context': repo.loads(row.get('audit_context_json'))})
        output[-1]['display'] = ads_display.history_display(output[-1], tz_name)
    success = max([s['last_success_ms'] or 0 for s in states] or [0])
    state = max(states, key=lambda s: max(s['last_attempt_ms'] or 0, s['dirty_since_ms'] or 0), default=None)
    status = state['status'] if state else 'never'
    if state and state['dirty_since_ms'] and state['dirty_since_ms'] > success and status == 'success':
        status = 'pending'
    return {'list': output, 'total': total, 'page': page, 'page_size': size, 'scope': ctx['scope'], 'view': view,
            'last_success_ms': success or None, 'sync_state': status,
            'sync_error': state['error_message'] if state else '', 'source': 'local', 'timezone': tz_name,
            'collection': collection}


def sync_scope(params, budget=25):
    """兼容原接口，只登记近期补采；网络消费由独立cron统一限速处理。"""
    from services.advertising.history.jobs import request_scope
    return request_scope(context(params, allow_shop=True))


