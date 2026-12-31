"""广告明细每次只查询一层，所有子查询必须携带经授权的店铺。"""
from core.database import transaction
from core.validation import DomainError
from services.business_reports import periods
from services.business_reports.filters import _parse_pagination, _to_json_serializable

FIELDS = ('impressions','clicks','ad_spend','orders_7d','sales_7d','orders_30d','sales_30d')
SUMS = ','.join(f'SUM(r.{key}) {key}' for key in FIELDS)
DIMENSIONS = {
    'campaign': ('campaign_id', 'campaign_name', ()),
    'ad_group': ('ad_group_id', 'ad_group_name', ('campaign_id',)),
    'asin': ('asin', 'sku', ('campaign_id', 'ad_group_id')),
    'legacy': ('asin', 'sku', ()),
}


def rates(row):
    row.update(ctr=periods.ratio(row['clicks'], row['impressions']),
               cpc=periods.ratio(row['ad_spend'], row['clicks']),
               cvr=periods.ratio(row['orders_7d'], row['clicks']))
    for window in ('7d','30d'):
        sales = row['sales_'+window]
        row['acos_'+window] = periods.ratio(row['ad_spend'], sales)
        row['roas_'+window] = periods.ratio(sales, row['ad_spend'])


def _read(cur, ids, first, last, group):
    cur.execute(f"""SELECT {group} period_start,r.shop_id,COUNT(*) days,
        COUNT(DISTINCT r.report_date) distinct_days,{SUMS}
        FROM report_advertising r WHERE r.report_type='daily' AND r.dimension_type='overall'
        AND r.shop_id IN %s AND r.report_date BETWEEN %s AND %s
        GROUP BY period_start,r.shop_id""", (ids, first, last))
    rows = cur.fetchall()
    if any(r['days'] != r['distinct_days'] for r in rows):
        raise RuntimeError('广告整体日报同店同日重复，已停止汇总')
    return rows


def _filters(args, sid, level, first, last):
    _, _, parents = DIMENSIONS[level]
    where = ["r.report_type='daily'",'r.shop_id=%s','r.report_date BETWEEN %s AND %s','r.dimension_type=%s']
    params = [sid, first, last, 'asin' if level=='legacy' else level]
    for key in parents:
        value = args.get(key)
        if not value or len(value)>128:
            raise DomainError('缺少广告上级编号')
        where.append(f'r.{key}=%s')
        params.append(value)
    if level=='legacy':
        where.append("(COALESCE(r.campaign_id,'')='' OR COALESCE(r.ad_group_id,'')='')")
    return ' FROM report_advertising r WHERE '+' AND '.join(where), params


def _detail(cur, args, shop, level):
    first, last = periods.date_range(args)
    if level=='trend':
        return _trend(cur,args,shop.id,first,last)
    if level not in DIMENSIONS:
        raise DomainError('广告层级无效')
    code, name, _ = DIMENSIONS[level]
    source, params = _filters(args,shop.id,level,first,last)
    page, size = _parse_pagination(args)
    cur.execute(f'SELECT COUNT(DISTINCT r.{code}) + IF(COUNT(*)>COUNT(r.{code}),1,0) n'+source,params)
    total = cur.fetchone()['n']
    cur.execute(f"""SELECT r.{code} code,MAX(r.{name}) label,COUNT(DISTINCT r.{name}) names,{SUMS}
        {source} GROUP BY r.{code} ORDER BY ad_spend DESC,r.{code} LIMIT %s OFFSET %s""",
        params+[size,(page-1)*size])
    rows = cur.fetchall()
    for row in rows:
        row[code] = row['code']
        if code=='asin' and row['names']>1:
            row['label']='多个 SKU'
        row['label'] = row['label'] or row['code'] or '未标识'
        row['leaf'] = code=='asin' or not row['code']
        rates(row)
    return dict(list=rows, total=total, page=page, page_size=size)


def _trend(cur,args,sid,first,last):
    kind=args.get('type','daily')
    spans=list(periods.intervals(first,last,kind))
    level='asin' if args.get('asin') else 'ad_group' if args.get('ad_group_id') else 'campaign'
    code=DIMENSIONS[level][0]
    if not args.get(code):
        raise DomainError('缺少广告维度编号')
    source,params=_filters(args,sid,level,first,last)
    cur.execute(f"""SELECT {periods.PERIODS[kind]} period_start,{SUMS} {source}
        AND r.{code}=%s GROUP BY period_start""",params+[args[code]])
    found={r.pop('period_start'):r for r in cur.fetchall()}
    trend=[]
    for key,start,end in spans:
        row=found.get(key,{})
        if row:
            rates(row)
        trend.append(dict(start=start.isoformat(),end=end.isoformat(),**row))
    return dict(trend=trend)


def workspace(args):
    level = args.get('level','period')
    with transaction() as cur:
        stores, meta = periods.scope(cur,args,ads=True)
        if level in ('period','shop'):
            result = periods.summary(cur,stores,args,FIELDS,rates,_read)
            if level=='shop' and result['list']:
                ids=tuple(r['shop_id'] for r in result['list'])
                cur.execute("""SELECT DISTINCT shop_id FROM report_advertising
                    WHERE shop_id IN %s AND report_type='daily' AND dimension_type='asin'
                    AND report_date BETWEEN %s AND %s
                    AND (COALESCE(campaign_id,'')='' OR COALESCE(ad_group_id,'')='')""",
                    (ids,args['start_date'],args['end_date']))
                legacy={r['shop_id'] for r in cur.fetchall()}
                for row in result['list']:
                    row['legacy']=row['shop_id'] in legacy
        else:
            result = _detail(cur,args,periods.require_store(stores,args),level)
        return _to_json_serializable({**meta, **result})
