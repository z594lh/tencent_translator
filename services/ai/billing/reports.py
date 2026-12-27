"""北京时间报表和补算。所有汇总、趋势、明细与导出使用同一次筛选口径。"""
from collections import Counter,defaultdict
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
import pymysql
from services.ai import database
from services.ai.core.codec import digest
from services.listing_performance.common import DomainError
from .records import BJ,read,policies
from .pricing import quote,tariff

FILTERS=('actor_id','scene','provider','model','slot','session')
GROUPS={'actor':('actor_id','actor'),'scene':('scene',),'provider':('provider',),'model':('provider','model'),
        'session':('session',),'legacy':('actor_id','actor','session','scene','provider','model')}
DIMENSIONS=('provider','model','scene','actor')


def period(params):
    today=(datetime.now(timezone.utc)+BJ).date()
    try:
        start=date.fromisoformat(params['start']) if params.get('start') else today-timedelta(days=29)
        end=date.fromisoformat(params['end']) if params.get('end') else today
        if start.year<2000 or end>today or not 0<=(end-start).days<366:
            raise ValueError()
    except (TypeError,ValueError):
        raise DomainError('请选择截至今天、跨度不超过 366 天的日期范围',422) from None
    return start,end,today


def matches(row,params):
    return all(not params.get(k) or row[k]==params[k] for k in FILTERS)


def money():
    return defaultdict(Decimal)


def bucket():
    return dict(calls=0,unknown=0,input=0,output=0,cached=0,ordinary=0,write=0,known_input=0,
                no_split=0,unpriced=0,estimated=0,amounts=money(),savings=money(),hit_rate=None)


def collect(group,row):
    group['calls']+=1
    for k in ('input','output'):
        group[k]+=row[k] or 0
    if row['input'] is None or row['output'] is None:
        group['unknown']+=1
    if row['cached'] is None:
        group['no_split']+=1
    else:
        for k in ('cached','ordinary','write'):
            group[k]+=row[k]
        group['known_input']+=row['input']
        if group['known_input']:
            group['hit_rate']=round(100*group['cached']/group['known_input'],2)
    if 'amount' in row:
        group['amounts'][row['currency']]+=row['amount']
        if row.get('saving') is not None:
            group['savings'][row['currency']]+=row['saving']
        if row.get('estimated_version'):
            group['estimated']+=1
    else:
        group['unpriced']+=1


def aggregate(rows,fields):
    groups={}
    for row in rows:
        key=tuple(row[k] for k in fields)
        if key not in groups:
            groups[key]={**dict(zip(fields,key)),**bucket()}
        collect(groups[key],row)
    return sorted(groups.values(),key=lambda r:r['input']+r['output'],reverse=True)


def entries(params):
    start,end,today=period(params)
    with database.transaction() as cur:
        versions=policies(cur)
        rows=list(read(cur,versions,datetime.combine(start,datetime.min.time())-BJ,
                       datetime.combine(end+timedelta(days=1),datetime.min.time())-BJ))
    return [r for r in rows if matches(r,params)]


def trends(rows,dimensions):
    """同名跨供应商模型及同名发起人分开统计，各币种单独绘图。"""
    series={k:{} for k in dimensions}
    for row in rows:
        if 'amount' not in row:
            continue
        for dimension,groups in series.items():
            key=tuple(row[k] for k in GROUPS[dimension])
            values=groups.setdefault((key,row['currency']),money())
            values[row['at'][:10]]+=row['amount']
    result={}
    for dimension,groups in series.items():
        result[dimension]=[]
        for (key,currency),values in groups.items():
            name=key[-1]
            if dimension=='model':
                name=f'{key[0]} / {name}'
            elif dimension=='actor':
                name=f'{name} (#{key[0]})'
            result[dimension].append(dict(name=name,currency=currency,values=values))
    return result


def report(params):
    start,end,today=period(params)
    dimension=params.get('series','scene')
    if dimension!='all' and dimension not in DIMENSIONS:
        raise DomainError('无效的费用分组',422)
    overall,month,total=bucket(),bucket(),bucket()
    daily={str(start+timedelta(days=i)):bucket() for i in range((end-start).days+1)}
    options={k:{} for k in FILTERS}
    selected=[]
    reasons=Counter()
    current_month=today.isoformat()[:7]
    with database.transaction() as cur:
        versions=policies(cur)
        for row in read(cur,versions):
            day=row['at'][:10]
            if day in daily:
                for k in FILTERS:
                    if k=='model' and params.get('provider') and row['provider']!=params['provider']:
                        continue
                    if row[k]:
                        options[k][row[k]]=row['actor'] if k=='actor_id' else row[k]
            if not matches(row,params):
                continue
            # 两项长期指标只忽略日期范围，其余条件与明细保持一致。
            collect(overall,row)
            if day[:7]==current_month:
                collect(month,row)
            if day not in daily:
                continue
            collect(total,row)
            collect(daily[day],row)
            if 'amount' not in row:
                reasons[row.get('reason') or '未记录原因']+=1
            selected.append(row)
    charts=trends(selected,DIMENSIONS if dimension=='all' else (dimension,))
    return dict(overall=overall,month=month,total=total,days=[dict(date=k,**v) for k,v in daily.items()],
                series=charts if dimension=='all' else charts[dimension],
                unpriced_reasons=dict(reasons.most_common()),
                groups={k:aggregate(selected,f) for k,f in GROUPS.items() if k!='legacy'},
                options=options,versions=list(versions),start=start,end=end,
                rows=[public(r) for r in selected[:20]])


def public(row):
    return {k:v for k,v in row.items() if k not in ('stamp','locked')}


def page(params):
    try:
        n=int(params.get('page','1'))
        if n<1:raise ValueError()
    except (ValueError,TypeError):
        raise DomainError('页码无效',422) from None
    rows=entries(params)
    return [public(r) for r in rows[(n-1)*20:n*20]]


def supplemental(body,actor):
    if not isinstance(body,dict) or type(body.get('version')) is not int or not isinstance(body.get('filters'),dict):
        raise DomainError('请选择已发布的费率版本',422)
    params=body['filters']
    version=body['version']
    if not params.get('start') or not params.get('end'):
        raise DomainError('请明确补算日期',422)
    with database.transaction() as cur:
        config=policies(cur).get(version)
    if not config:
        raise DomainError('费率版本不存在',422)
    pending=[]
    breakdown={}
    amounts=money()
    for row in entries(params):
        if row['locked'] or 'amount' in row or row['state'] in ('pending','registered'):
            continue
        result=quote(row,tariff(config,row['provider'],row['model'],row['at']))
        if 'amount' in result:
            pending.append((row['id'],row['stamp'],version,result['currency'],result['amount'],actor))
            amounts[result['currency']]+=result['amount']
            group=breakdown.setdefault((row['provider'],row['model'],result['band']),dict(
                provider=row['provider'],model=row['model'],currency=result['currency'],
                band=result['band'],rates=result['rates'],count=0,amount=Decimal(0)))
            group['count']+=1
            group['amount']+=result['amount']
    token=digest([params,version,pending])
    if 'confirm' in body:
        if not pending or token!=body['confirm']:
            raise DomainError('补算范围已变化，请重新预览',409)
        try:
            with database.transaction(True) as cur:
                cur.executemany("""INSERT INTO ai_usage_estimates
                    (source_key,usage_hash,policy_version,currency,amount,actor_id,created_at)
                    VALUES (%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(3))""",pending)
        except pymysql.IntegrityError:
            raise DomainError('已有记录完成补算，请刷新',409) from None
    return dict(count=len(pending),amounts=amounts,token=token,models=list(breakdown.values()))
