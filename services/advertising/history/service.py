"""广告历史只读本地。仅显式手动补查访问平台。"""
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from services.incident_center.business import sync_result
from services.permissions.shop_scope import current
from services.advertising.history import manual, repository as repo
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


def context(params):
    scope = params.get('scope') or ('group' if params.get('ad_group_id') else 'campaign')
    try:
        shop_id = identities.positive_id(params.get('shop_id'), 'shop_id')
        if not current().allows(shop_id):
            raise HistoryError('没有该店铺的数据权限', 403)
        acct = repo.account(shop_id)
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


def _dates(params, now, *, manual_request=False):
    tz_name = params.get('timezone') or 'Asia/Shanghai'
    if tz_name not in QUERY_TIMEZONES:
        raise HistoryError('历史时区无效')
    display_tz = ZoneInfo(tz_name)
    today = (now or datetime.now(timezone.utc)).astimezone(display_tz).replace(hour=0, minute=0, second=0, microsecond=0)
    if manual_request and (not params.get('start_date') or not params.get('end_date')):
        raise HistoryError('请选择补查日期')
    start = _date(params.get('start_date') or (today - timedelta(days=89)).strftime('%Y-%m-%d'), '开始日期', display_tz)
    end = _date(params.get('end_date') or today.strftime('%Y-%m-%d'), '结束日期', display_tz)
    if start > end or end > today:
        raise HistoryError('日期范围无效，结束日期不能晚于今天')
    if manual_request and (end-start > timedelta(days=6) or start < today-timedelta(days=89)):
        raise HistoryError('请在最近90天内选择最多7个自然日')
    return tz_name, int(start.timestamp()*1000), int((end+timedelta(days=1)).timestamp()*1000)-1


def sync_scope(params):
    ctx = context(params)
    now = datetime.now(timezone.utc)
    tz, lo, hi = _dates(params, now, manual_request=True)
    kind = params.get('entity_type')

    def observe(error=None):
        # 同一账户、对象、类型和自然日窗口完整提交后，才能恢复此前同范围告警。
        sync_result('ads', 'history_manual', '广告历史手动补查未完成', ctx['shop_id'],
                    error is not None, error=error, market=ctx['marketplace_id'],
                    scope=(ctx['credential_group_id'], ctx['region'], ctx['profile_id']),
                    ref=(ctx['campaign_id'], ctx['ad_group_id'], kind, tz, lo, hi))

    try:
        result = manual.fetch(ctx, kind, lo, min(hi, int(now.timestamp() * 1000)))
    except Exception as exc:
        if isinstance(exc, HistoryError) and exc.code < 500:
            raise
        observe(exc)
        failure = exc if isinstance(exc, HistoryError) else HistoryError(
            '平台历史补查未完成，请刷新本地记录后核对', 502)
        failure.incident_observed = True
        raise failure from None
    observe()
    return result


def query(params, now=None):
    ctx = context(params)
    tz_name, lo, hi = _dates(params, now)
    page = _integer(params.get('page', 1), '页码')
    size = _integer(params.get('page_size', 50), '每页条数')
    if size not in (20, 50, 100, 200) or not 1 <= page <= 100000:
        raise HistoryError('分页范围无效')
    where = ['shop_id=%s', 'marketplace_id=%s', 'credential_group_id=%s', 'region=%s', 'profile_id=%s', 'campaign_id=%s', 'merged_into_id IS NULL', 'event_time_ms BETWEEN %s AND %s']
    args = [ctx['shop_id'], ctx['marketplace_id'], ctx['credential_group_id'], ctx['region'], ctx['profile_id'], str(ctx['campaign_id']), lo, hi]
    if ctx['scope'] == 'group':
        where.append('ad_group_id=%s'); args.append(str(ctx['ad_group_id']))
    # 活动历史的后台口径不包含广告组内事件，但包含活动级否定投放。
    # 旧接口显式 include_children 的行为保持，新页面使用 view 消除歧义。
    view = params.get('view') or ('all' if params.get('include_children') == '1' else
                                  'entity' if params.get('include_children') == '0' else 'console')
    if view not in ('console', 'all', 'entity', 'operations'):
        raise HistoryError('历史范围无效')
    if view == 'operations':
        operation_conditions(where, args)
        origin = params.get('origin')
        if origin:
            ai = "COALESCE(JSON_UNQUOTE(JSON_EXTRACT(audit_context_json,'$.source')),'')='AI'"
            approved = "COALESCE(JSON_UNQUOTE(JSON_EXTRACT(audit_context_json,'$.confirmation_id')),'') NOT IN ('','null','0')"
            origins = {
                'platform': "source='PLATFORM'",
                'human': f"source='ERP' AND NOT ({ai})",
                'daily': f"source='ERP' AND ({ai}) AND NOT ({approved})",
                'approved': f"source='ERP' AND ({ai}) AND ({approved})",
            }
            if origin not in origins:
                raise HistoryError('操作来源无效')
            where.append(origins[origin])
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
    output = [history_item(row, tz_name, operations=view == 'operations') for row in rows]
    return {'list': output, 'total': total, 'page': page, 'page_size': size, 'scope': ctx['scope'], 'view': view,
            'source': 'local', 'timezone': tz_name}


def operation_conditions(where, args):
    # 运营视图只读取本地已记录的人工/AI 操作和平台变更，先过滤再分页。
    changes = sorted(FILTERS - {'IN_BUDGET'})
    where.append('change_type IN (' + ','.join(['%s'] * len(changes)) + ')')
    args.extend(changes)
    where.append("""(change_type<>'STATUS' OR UPPER(JSON_UNQUOTE(new_value))
        IN ('ENABLED','PAUSED','ARCHIVED','CREATED','DELETED'))""")
    where.append("(source='PLATFORM' OR (source='ERP' AND write_status<>'failed'))")


def history_item(row, tz_name, *, operations=False):
    item = {
        'id': str(row['id']), 'entityType': row['entity_type'], 'entityId': row['entity_id'],
        'campaignId': row['campaign_id'], 'adGroupId': row['ad_group_id'],
        'entityName': row['entity_name'], 'changeType': row['change_type'],
        'previousValue': repo.loads(row['previous_value']), 'newValue': repo.loads(row['new_value']),
        'timestamp': row['event_time_ms'], 'metadata': repo.loads(row['metadata']) or {},
        'source': row['source'], 'sync_status': row['sync_status'], 'write_status': row['write_status'],
        'operator_name': row['operator_name'], 'local_started_ms': row['local_started_ms'],
        'platform_time_ms': row['platform_time_ms'], 'match_method': row['match_method'],
        'error_message': row['error_message'], 'local_before': repo.loads(row['local_before']),
        'local_after': repo.loads(row['local_after']), 'audit_context': repo.loads(row.get('audit_context_json'))}
    item['display'] = ads_display.history_display(item, tz_name)
    if operations:
        audit = item.get('audit_context') or {}
        item['origin'] = ('platform' if item['source'] == 'PLATFORM' else
                          'human' if audit.get('source') != 'AI' else
                          'approved' if audit.get('confirmation_id') else 'daily')
        # 首页不下发审计原文和与运营记录无关的对话身份。
        return {k: item[k] for k in ('id', 'display', 'timestamp', 'changeType', 'entityType',
                                           'operator_name', 'origin', 'write_status', 'source')}
    return item
