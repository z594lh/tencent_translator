"""CPC 单店查询。先按报告维度聚合，再与实体关联，防止无投放实体丢失和多层重复计费。"""
from datetime import date
from decimal import Decimal, InvalidOperation

from core.database import transaction
from core.validation import DomainError, positive_id
from services.permissions.shop_scope import current
from services.shops import markets
from .display import AUTO_LABELS
from .metrics import _map_entity_row, _parse_date_range, _parse_pagination, _compute_metrics

# 表名、字段名与排序全部来自本地常量。
_LEVELS = {
    'campaign': ('campaigns', 'spCampaigns', 'campaign_id', 'name',
                 'name targeting_type daily_budget start_date end_date bidding last_update_datetime synced_at re_open_day'),
    'product': ('product_ads', 'spAdvertisedProduct', 'campaign_id ad_group_id ad_id', 'asin', 'asin sku'),
    'target': ('targets', 'spTargeting', 'campaign_id ad_group_id target_id', 'resolved_expression', 'resolved_expression bid'),
    'group': ('ad_groups', 'spAdvertisedProduct', 'campaign_id ad_group_id', 'name', 'name default_bid'),
    'keyword': ('keywords', 'spTargeting', 'campaign_id ad_group_id keyword_id', 'keyword_text', 'keyword_text match_type bid'),
}
_BASE = ('impressions', 'clicks', 'cost', 'purchases_7d', 'sales_7d')
_RATIOS = {'ctr': ('clicks', 'impressions', 100), 'cpc': ('cost', 'clicks', 1),
           'cvr': ('purchases_7d', 'clicks', 100), 'cpa': ('cost', 'purchases_7d', 1),
           'acos': ('cost', 'sales_7d', 100), 'roas': ('sales_7d', 'cost', 1)}
_OPS = {'gte': '>=', 'lte': '<=', 'gt': '>', 'lt': '<'}
_ACTIVE = """JOIN amazon_shops s ON s.id=a.shop_id AND s.status=1 AND s.ads_profile_id=a.profile_id"""


# SP 投放报告通常将定向 ID 放在 keyword_id。只按实体编号关联，避免同名表达式合并。
TARGET_ID = 'COALESCE(NULLIF(r.targeting_id,0),r.keyword_id)'


def _shop(args):
    if hasattr(args, 'getlist') and len(args.getlist('shop_id')) != 1:
        raise DomainError('请选择一个店铺')
    sid = positive_id(args.get('shop_id'), '店铺')
    current().require(sid)
    return sid


# r 为原始报告。早期无批次号按店铺保留，已有批次必须属于当前广告账户。
REPORT_SCOPE = """EXISTS (
    SELECT 1 FROM amazon_shops rs
    WHERE rs.id=r.shop_id AND rs.status=1 AND rs.ads_profile_id IS NOT NULL
    AND (r.report_import_id IS NULL OR EXISTS (
         SELECT 1 FROM amazon_ads_report_imports i WHERE i.id=r.report_import_id
         AND i.shop_id=r.shop_id AND i.profile_id=rs.ads_profile_id AND i.credential_group_id=rs.credential_group_id
         AND i.marketplace_id=rs.marketplace_id AND i.region=rs.region AND i.report_type=r.report_type
         AND i.report_date=r.report_date)))"""


def _ranges(args, fields):
    clauses, values = [], []
    for field in fields:
        for suffix, op in _OPS.items():
            raw = args.get(f'{field}_{suffix}')
            if raw is None or raw == '':
                continue
            try:
                value = Decimal(str(raw))
                if not value.is_finite() or value.copy_abs() > 10**15 or value.as_tuple().exponent < -20:
                    raise ValueError()
            except (InvalidOperation, ValueError):
                raise DomainError('筛选数值无效') from None
            clauses.append(f'd.{field} {op} %s')
            values.append(value)
    return (' WHERE ' + ' AND '.join(clauses) if clauses else ''), values


def _source(level, args, sid):
    table, kind, key, name, extra = _LEVELS[level]
    keys = key.split()
    start, end = _parse_date_range(args)
    try:
        if date.fromisoformat(start) > date.fromisoformat(end):
            raise ValueError()
    except ValueError:
        raise DomainError('请选择有效的统计日期') from None
    campaign = level == 'campaign'
    fields = keys + ['state', 'serving_status'] + extra.split()
    sums = _BASE + (('purchases_14d', 'purchases_30d', 'sales_14d', 'sales_30d') if campaign else ())
    entity = 'a' if campaign else 'e'
    where, values = ['a.shop_id=%s'], [sid]
    report_where = ['r.shop_id=%s', 'r.report_type=%s', 'r.report_date BETWEEN %s AND %s']
    params = [sid, kind, start, end]
    for field in keys[:-1]:
        if args.get(field) or level == 'group':
            value = positive_id(args.get(field), field)
            where.append(f'{entity}.{field}=%s')
            values.append(value)
            report_where.append(f'r.{field}=%s')
            params.append(value)
    search = args.get('search', '').strip()
    if level == 'target' and args.get('auto_only'):
        where.append("a.targeting_type='AUTO'")
    if search and level == 'product':
        where.append('(e.asin LIKE %s OR e.sku LIKE %s)')
        values.extend([f'%{search}%', f'%{search}%'])
    elif search and level == 'target':
        codes = [key for key, text in AUTO_LABELS.items() if search in text]
        matches = ['e.resolved_expression LIKE %s', 'CAST(e.target_id AS CHAR)=%s']
        values.extend([f'%{search}%', search])
        if codes:
            matches.append('e.resolved_expression IN (' + ','.join(['%s'] * len(codes)) + ')')
            values.extend(codes)
        where.append('(' + ' OR '.join(matches) + ')')
    elif search:
        where.append(f'({entity}.{name} LIKE %s OR CAST({entity}.{keys[-1]} AS CHAR)=%s)')
        values.extend([f'%{search}%', search])
    for field in ('state', 'serving_status', 'targeting_type'):
        value = args.get(field, '').strip()
        if value and field in fields:
            exclude = field == 'state' and value == 'unarchived'
            where.append(f"{entity}.{field} {'<>' if exclude else '='} %s")
            values.append('archived' if exclude else value)

    dimensions = {k: 'r.' + k for k in keys}
    if level == 'target':
        dimensions['target_id'] = TARGET_ID
    if level == 'product':
        # 推广商品报告通常没有 ad_id，仅在同活动、组、ASIN 和 SKU 唯一时归属。
        dimensions['ad_id'] = '''COALESCE(NULLIF(r.ad_id,0), (
            SELECT IF(COUNT(*)=1,MIN(pa.ad_id),NULL) FROM amazon_ads_product_ads pa
            WHERE pa.campaign_id=r.campaign_id AND pa.ad_group_id=r.ad_group_id
            AND BINARY pa.asin=BINARY r.advertised_asin AND BINARY pa.sku=BINARY r.advertised_sku))'''
    group = ','.join(f'{expr} AS {k}' for k, expr in dimensions.items())
    group_indexes = ','.join(str(i+1) for i in range(len(keys)))
    measures = ','.join(f'SUM(r.{k}) AS {k}' for k in sums)
    # 早期报表没有批次号，仍按原店铺和实体归属；带批次的报表额外匹配当前广告账户。
    facts = f"""SELECT {group}, {measures}, MAX(r.top_of_search_impression_share) AS top_of_search_impression_share
        FROM amazon_ads_raw_reports r
        WHERE {' AND '.join(report_where)} AND {REPORT_SCOPE}
        GROUP BY {group_indexes}"""
    parent = '' if campaign else 'JOIN amazon_ads_campaigns a ON a.campaign_id=e.campaign_id'
    parent += ' ' + _ACTIVE
    join = ' AND '.join(f'm.{k}={entity}.{k}' for k in keys)
    select = [f'{entity}.{k}' for k in fields]
    select += [f'COALESCE(m.{k},0) AS {k}' for k in sums + ('top_of_search_impression_share',)]
    select += [f'COALESCE(m.{num},0)*{factor}/NULLIF(m.{den},0) AS {alias}'
               for alias, (num, den, factor) in _RATIOS.items()]
    if level == 'target':
        parent += ' JOIN amazon_ads_ad_groups g ON g.campaign_id=e.campaign_id AND g.ad_group_id=e.ad_group_id'
        select.append('g.default_bid AS ad_group_default_bid')
    if level == 'product':
        # 展示资料仅关联到本店本站同 SKU，不能放大已归集的报表金额。
        parent += ''' LEFT JOIN amazon_listings l ON l.id=(SELECT MIN(x.id) FROM amazon_listings x
            WHERE x.shop_id=a.shop_id AND BINARY x.marketplace_id=BINARY s.marketplace_id
              AND BINARY x.asin=BINARY e.asin AND BINARY x.sku=BINARY e.sku)'''
        select.extend(['l.main_image_url', 'l.item_name'])
    if campaign:
        # 每店一次归集创建事件，避免活动逐行扫描历史。无需为首屏访问平台。
        parent += """ LEFT JOIN (
            SELECT h.shop_id,h.campaign_id,MIN(h.platform_time_ms) AS created_ms
            FROM amazon_ads_history h JOIN amazon_shops hs ON hs.id=h.shop_id
            WHERE h.shop_id=%s AND h.region=hs.region AND h.profile_id=hs.ads_profile_id
              AND h.marketplace_id=hs.marketplace_id AND h.credential_group_id=hs.credential_group_id
              AND h.entity_type='CAMPAIGN' AND h.change_type='CREATED'
              AND h.merged_into_id IS NULL AND h.platform_time_ms>0
            GROUP BY h.shop_id,h.campaign_id
        ) history ON history.shop_id=a.shop_id AND history.campaign_id=a.campaign_id"""
        params.insert(0, sid)
        select.append('history.created_ms')
    sql = f"""SELECT {','.join(select)} FROM amazon_ads_{table} {entity}
        {parent} LEFT JOIN ({facts}) m ON {join} WHERE {' AND '.join(where)}"""
    allowed = set(_BASE) | _RATIOS.keys() | ({'daily_budget','default_bid','bid'} & set(fields))
    conditions, bounds = _ranges(args, sorted(allowed))
    allowed.update({name, 'state', 'serving_status', 'match_type', 'start_date'} & set(fields))
    return f'({sql}) d{conditions}', params + values + bounds, allowed, keys[-1]


def _numbers(row):
    return {k: float(v) if isinstance(v, Decimal) else v for k, v in row.items()}


def listing(level, args):
    try:
        sid = _shop(args)
        source, params, allowed, key = _source(level, args, sid)
    except DomainError as exc:
        return {'status': 'error', 'message': str(exc)}, exc.status
    page, size = _parse_pagination(args)
    campaign = level == 'campaign'
    export = level == 'target' or campaign and args.get('export') == 'all'
    order = args.get('sort_by', '')
    direction = 'DESC' if args.get('sort_dir', 'desc').lower() == 'desc' else 'ASC'
    if campaign and order not in allowed:
        # 日期精度的开始日排在对应 UTC 日的开头，避免依赖 MySQL 服务器时区。
        sort_expr = "COALESCE(d.created_ms, DATEDIFF(d.start_date,'1970-01-01')*86400000)"
        direction = 'DESC' if order == 'created' and args.get('sort_dir') == 'desc' else 'ASC'
    else:
        sort_expr = 'd.' + (order if order in allowed else 'cost')
    summary = None
    with transaction() as cur:
        cur.execute('SELECT marketplace_id FROM amazon_shops WHERE id=%s AND status=1', (sid,))
        shop = cur.fetchone()
        if not shop:
            return {'status': 'error', 'message': '当前店铺不可用'}, 404
        site = markets.accounting(shop['marketplace_id'], markets.overrides())
        if not export:
            totals = ','.join('COALESCE(SUM(d.{0}),0) AS {0}'.format(k) for k in _BASE)
            cur.execute(f'SELECT COUNT(*) AS total,{totals} FROM {source}', params)
            summary = _numbers(cur.fetchone())
            total = summary.pop('total')
            _compute_metrics(summary)
            page = min(page, max(1, (total + size - 1) // size))
        sql = f'SELECT d.* FROM {source} ORDER BY {sort_expr} IS NULL,{sort_expr} {direction},d.{key} ASC'
        if not export:
            sql += ' LIMIT %s OFFSET %s'
            params += [size, (page - 1) * size]
        cur.execute(sql, params)
        rows = [_map_entity_row(_numbers(r)) for r in cur.fetchall()]
    return {'status': 'success', 'data': {'list': rows, 'total': len(rows) if export else total,
                                          'page': page, 'summary': summary, 'user_id': current().actor,
                                          'currency': site[1] if site else '', 'timezone': str(site[0]) if site else 'UTC'}}


def detail(args, campaign_id=None, ad_group_id=None):
    try:
        sid = _shop(args)
        if ad_group_id and args.get('campaign_id'):
            campaign_id = positive_id(args['campaign_id'], '广告活动')
    except DomainError as exc:
        return {'status': 'error', 'message': str(exc)}, exc.status
    fields, join = 'a.*', ''
    where, params = ['a.shop_id=%s'], [sid]
    if ad_group_id is not None:
        fields, join = 'g.*', 'JOIN amazon_ads_ad_groups g ON g.campaign_id=a.campaign_id'
        where.append('g.ad_group_id=%s')
        params.append(ad_group_id)
    if campaign_id is not None:
        where.append('a.campaign_id=%s')
        params.append(campaign_id)
    with transaction() as cur:
        cur.execute(f"SELECT {fields} FROM amazon_ads_campaigns a {_ACTIVE} {join} WHERE {' AND '.join(where)}", params)
        row = cur.fetchone()
    if not row:
        return {'status': 'error', 'message': '当前店铺下找不到该广告，请重新选择'}, 404
    return {'status': 'success', 'data': _map_entity_row(row)}
