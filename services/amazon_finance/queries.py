"""查询均按当前账户身份、原币及站点当地左闭右开区间。"""
import json
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal

from . import daily
from .accounts import accounts
from .ledger import CASH, INCOME_TYPES
from .settlements import shared_batches


class Invalid(ValueError):
    pass


ACCOUNT_TYPES = {'standard':'Standard Orders','invoiced':'Invoiced Orders'}
BASES = {'standard':'标准订单','invoiced':'发票订单','all':'全部订单','released':'全部订单 · 已释放'}


def scalar(value):
    if isinstance(value,Decimal):
        return format(value,'f')
    if isinstance(value,(datetime,date)):
        return value.isoformat()
    raise TypeError()


def options(cur):
    shops = []
    for sid,name,a in accounts(cur):
        if not a:
            shops.append(dict(id=sid,name=name,disabled=True))
            continue
        cur.execute("""SELECT currency, MIN(posted_at) first_day FROM amazon_finance_events
            WHERE scope_id=%s GROUP BY currency""",(a.scope,))
        first = {r['currency']:a.local(r['first_day']).date() for r in cur.fetchall()}
        shops.append(dict(id=sid,name=name,market=a.market,zone=a.zone.key,currency=a.currency,
                          currencies=sorted(set(first)|{a.currency}),first=first,
                          today=a.local(datetime.utcnow()).date()))
    return shops


@dataclass
class Period:
    account: object
    currency: str
    start: datetime
    end: datetime
    basis: str = 'released'

    @property
    def params(self):
        return (self.account.scope,self.currency,self.start,self.end)

    @property
    def by_transaction(self):
        return self.basis != 'released'

    def filtered(self,sql):
        if self.basis in ACCOUNT_TYPES:
            return sql+' AND e.account_type=%s',self.params+(ACCOUNT_TYPES[self.basis],)
        return sql,self.params


def period(cur,args):
    try:
        sid = int(args.get('shop_id',''))
        left,right = (date.fromisoformat(args.get(k,'')) for k in ('start','end'))
        if right<left or left.year<2000 or right.year>2100:
            raise Invalid()
    except ValueError:
        raise Invalid('请选择店铺和有效日期范围') from None
    a = next((x for i,_,x in accounts(cur) if i==sid),None)
    currency = args.get('currency','')
    if not a or not re.fullmatch('[A-Z]{3}',currency):
        raise Invalid('店铺不可用或币种无效')
    basis = args.get('basis','released')
    if basis not in BASES:
        raise Invalid('请选择有效的核算口径')
    return Period(a,currency,daily.midnight(a,left),daily.midnight(a,right+daily.DAY),basis)


# 延迟状态在后续更新前仍可能存在。跨期寻找关联记录，不按订单号合并拆单。
BUCKET = """CASE
 WHEN e.status IN ('DEFERRED_RELEASED','DEFERRED') AND (EXISTS (
 SELECT 1 FROM amazon_finance_events r WHERE r.scope_id=e.scope_id AND r.status='RELEASED'
 AND r.currency=e.currency AND r.kind=e.kind AND r.amount=e.amount
 AND r.deferred_id=e.transaction_id) OR (e.release_id IS NOT NULL AND EXISTS (
 SELECT 1 FROM amazon_finance_events r WHERE r.scope_id=e.scope_id AND r.status='RELEASED'
 AND r.currency=e.currency AND r.kind=e.kind AND r.amount=e.amount
 AND r.transaction_id=e.release_id))) THEN 'linked'
 WHEN e.status='DEFERRED_RELEASED' THEN 'unknown'
 WHEN e.status='DEFERRED' THEN 'pending'
 WHEN e.status<>'RELEASED' THEN 'unknown'
 WHEN e.deferred_id IS NOT NULL AND EXISTS (
 SELECT 1 FROM amazon_finance_events r WHERE r.scope_id=e.scope_id AND r.status='RELEASED'
 AND r.deferred_id=e.deferred_id AND r.transaction_id<>e.transaction_id) THEN 'unknown'
 WHEN e.kind IN ('""" + "','".join(sorted(CASH)) + """') THEN 'cash'
 WHEN e.kind IN ('""" + "','".join(sorted(INCOME_TYPES)) + """') THEN 'booked'
 ELSE 'unknown' END"""
# 原交易日口径计入暂缓原单，后续释放副本仅用于关联。缺失原单时不把释放日当作交易日。
MICRO_DEPOSIT = "IF(l.item_path='Expenses / MicroDeposit','booked','cash')"
TRANSACTION_RULE = """CASE
 WHEN e.status NOT IN ('DEFERRED','DEFERRED_RELEASED','RELEASED') THEN 'unknown'
 WHEN e.status='RELEASED' AND e.deferred_id IS NOT NULL THEN
   CASE WHEN EXISTS (SELECT 1 FROM amazon_finance_events d
     WHERE d.scope_id=e.scope_id AND d.transaction_id=e.deferred_id
     AND d.status IN ('DEFERRED','DEFERRED_RELEASED') AND d.currency=e.currency
     AND d.amount=e.amount AND d.kind=e.kind AND d.account_type<=>e.account_type)
     THEN 'linked' ELSE 'unknown' END
 WHEN e.status='RELEASED' AND EXISTS (SELECT 1 FROM amazon_finance_events d
     WHERE d.scope_id=e.scope_id AND d.release_id=e.transaction_id
     AND d.status IN ('DEFERRED','DEFERRED_RELEASED')) THEN 'linked'
 WHEN e.kind='AdhocDisbursement' THEN {adhoc}
 WHEN e.kind IN ('""" + "','".join(sorted(CASH)) + """') THEN 'cash'
 WHEN e.kind IN ('""" + "','".join(sorted(INCOME_TYPES)) + """') THEN 'booked'
 ELSE 'unknown' END"""
# 小额验证款要看拆分行，其他状态均可在交易级别判定。
TRANSACTION_BUCKET = TRANSACTION_RULE.format(adhoc=MICRO_DEPOSIT)
TRANSACTION_EVENT = TRANSACTION_RULE.format(adhoc="'adhoc'")
PERIOD_FILTER = """ WHERE e.scope_id=%s AND e.currency=%s AND e.posted_at>=%s AND e.posted_at<%s"""
BASE = """ FROM amazon_finance_events e JOIN amazon_finance_entries l
 ON l.scope_id=e.scope_id AND l.transaction_id=e.transaction_id""" + PERIOD_FILTER


def financial_section(path):
    # 依据平台原始路径归组，退款、返还和追溯调整保留原符号。
    leaf = path.rsplit(' / ',1)[-1]
    if leaf in ('ProductCharges','Shipping','RecommerceLiquidation','FBAInventoryReimbursement',
                'PromoRebates','Tax','Retrocharge','RetrochargeReversal'):
        return 'earnings'
    if leaf in ('Other','MicroDeposit'):
        return 'other'
    if path.startswith(('Expenses / ','Refunded Expenses / ')) or leaf=='StorageBillingFee':
        return 'fees'
    return 'other'


def reconciliation(cur,p):
    shared_groups,shared_docs = shared_batches(cur,p.account)
    # 资金划拨流水往往记在下一期，使用结算组的实际转账日，不计入该期收入。
    cur.execute("""SELECT g.group_id, g.state,g.started,g.ended,g.amount,g.opening,
        g.transfer_status,g.transferred,g.converted,g.converted_currency,g.checked_at,
        IF(g.transferred>=%s AND g.transferred<%s,1,0) in_period
        FROM amazon_financial_event_groups g WHERE g.scope_id=%s AND g.currency=%s
        ORDER BY g.started DESC""",(p.start,p.end,p.account.scope,p.currency))
    rows = cur.fetchall()
    cur.execute("""SELECT group_id,COUNT(DISTINCT settlement_id) n,MIN(settlement_id) settlement_id,
      CASE WHEN COUNT(account_type)=COUNT(*) AND COUNT(DISTINCT account_type)=1
           THEN MIN(account_type) END AS account_type,
      SUM(IF(status='RELEASED' AND kind<>'Transfer',amount,0)) net
      FROM amazon_finance_events WHERE scope_id=%s AND currency=%s GROUP BY group_id""",p.params[:2])
    ledger = {r['group_id']:r for r in cur.fetchall()}
    cur.execute("""SELECT settlement_id,MAX(IF(line_no=0,amount,NULL)) total,
        SUM(IF(line_no>0,amount,0)) AS line_sum FROM amazon_settlement_items
        WHERE scope_id=%s AND currency=%s GROUP BY settlement_id""",p.params[:2])
    docs = {r['settlement_id']:r for r in cur.fetchall()}
    payments = lifetime = Decimal(0)
    attributable = 0
    groups = []
    for row in rows:
        info = ledger.get(row.pop('group_id'),{})
        if not info or info['group_id'] in shared_groups or info['settlement_id'] in shared_docs:
            continue
        attributable += 1
        success = row['transfer_status']=='Succeeded' and row['amount']>0 and row['state']=='Closed'
        if success:
            lifetime += row['amount']
            if row['in_period']:
                payments += row['amount']
        if not row['in_period'] and (row['started']>=p.end or (row['ended'] and row['ended']<=p.start)):
            continue
        key = info.get('settlement_id') if info.get('n')==1 else None
        report = docs.get(key, {})
        expected = None if row['opening'] is None or info.get('net') is None else row['opening']+info['net']
        diff = row['amount']-expected if expected is not None else None
        row.update(settlement_id=key,account_type=info['account_type'],period_net=info['net'],
                   report=report.get('total'),lines=report.get('line_sum'),
                   expected=expected,difference=diff,success=bool(success))
        for field in ('started','ended','transferred','checked_at'):
            row[field] = p.account.local(row[field])
        groups.append(row)
    return dict(groups=groups,paid=payments if attributable else None,lifetime=lifetime if attributable else None,
                shared=bool(shared_groups or shared_docs))


def summary(cur,p,view='full'):
    if view not in ('overview','settlements','full'):
        raise Invalid('无效的财务视图')
    result = dict(basis=p.basis,basis_label=BASES[p.basis])
    cur.execute('SELECT component,updated_at,covered_from,covered_to,issue FROM amazon_finance_progress WHERE scope_id=%s',
                (p.account.scope,))
    progress = {r['component']:{k:p.account.local(v) if isinstance(v,datetime) else v for k,v in r.items()} for r in cur.fetchall()}
    result['progress'] = progress
    if view=='overview':
        # 多站点仍保留共用批次告警，无需提前查询余额及逐批对账。
        result['shared'] = any(shared_batches(cur,p.account))
    else:
        result.update(settlement_summary(cur,p))
    if result['shared']:
        progress['ownership'] = dict(issue='存在跨站共用结算批次，已排除相关划拨并隐藏无法分摊的余额快照')
    if view!='settlements':
        cached = daily.read(cur,p)
        if cached is None:
            # 未汇总时仍须核验原始拆分，不能因缺失费用而显示偏高的金额。
            try:
                check_source(cur,p)
            except daily.InconsistentLedger as exc:
                raise Invalid(str(exc)) from exc
            progress.setdefault('daily',{})['issue'] = '日汇总待更新，本次已按原始流水实时核算'
            result.update(overview(cur,p))
        else:
            result.update(daily.present(*cached,p.basis in ACCOUNT_TYPES))
    return result


def settlement_summary(cur,p):
    result = reconciliation(cur,p)
    cur.execute("""SELECT amount,observed_at,group_count,business_day FROM amazon_balance_snapshots
        WHERE scope_id=%s AND currency=%s ORDER BY observed_at DESC""",p.params[:2])
    snapshots = cur.fetchall()
    if result['shared']:
        snapshots = []
    def snapshot(row):
        return dict(row,observed_at=p.account.local(row['observed_at']))
    result['balance'] = snapshot(snapshots[0]) if snapshots else None
    result['snapshots'] = [snapshot(x) for x in snapshots if p.start<=x['observed_at']<p.end]
    cur.execute("""SELECT SUM(e.amount) amount,COUNT(*) n FROM amazon_finance_events e
        WHERE e.scope_id=%s AND e.currency=%s AND e.status='DEFERRED' AND ("""+BUCKET+")='pending'",p.params[:2])
    result['pending'] = cur.fetchone()
    return result


def business_date_sql(p,alias='t'):
    """用站点时区计算 UTC 偏移变化点，避免依赖数据库时区表或固定时差。"""
    def offset(dt):
        return int(p.account.local(dt).utcoffset().total_seconds())

    start = p.start
    seconds = offset(start)
    cases,params = [],[]
    while start < p.end:
        stop = min(start+timedelta(days=1),p.end)
        following = offset(stop)
        if following != seconds:
            # 在发生切换的那一天二分定位到秒，夏令时重复的一小时仍归同一天。
            lo,hi = start,stop
            while (hi-lo).total_seconds()>1:
                mid = lo+timedelta(seconds=int((hi-lo).total_seconds())//2)
                if offset(mid)==seconds:
                    lo = mid
                else:
                    hi = mid
            cases.append(f'WHEN {alias}.posted_at<%s THEN %s')
            params.extend((hi,seconds))
            seconds = following
        start = stop
    shift = 'CASE '+' '.join(cases)+' ELSE %s END' if cases else '%s'
    return f'DATE(TIMESTAMPADD(SECOND,{shift},{alias}.posted_at))',tuple(params)+(seconds,)


def grouped_entries(cur,p):
    day,offsets = business_date_sql(p)
    event = TRANSACTION_EVENT if p.by_transaction else BUCKET
    events,params = p.filtered(f"""SELECT e.scope_id,e.transaction_id,e.posted_at,{event} event_bucket
        FROM amazon_finance_events e {PERIOD_FILTER}""")
    # MySQL/MariaDB 的无限行数 LIMIT 阻止派生表被合并，让关联判断每笔交易仅做一次。
    # 必须分别加总正负金额，冲抵后再分会丢失收入、支出和明细行数。
    cur.execute(f"""SELECT {day} business_day,l.category,l.item_path,
        IF(t.event_bucket='adhoc',{MICRO_DEPOSIT},t.event_bucket) bucket,COUNT(*) n,
        SUM(IF(l.amount>=0,l.amount,NULL)) positive,SUM(IF(l.amount<=0,l.amount,NULL)) negative
        FROM ({events} LIMIT 18446744073709551615) t
        JOIN amazon_finance_entries l ON l.scope_id=t.scope_id AND l.transaction_id=t.transaction_id
        GROUP BY business_day,l.category,l.item_path,bucket""",offsets+params)
    return cur.fetchall()


def check_source(cur,p):
    # 逐笔检查拆分，不允许多笔正负差额互抵后通过验证。
    cur.execute("""SELECT SUM(bad) bad,SUM(line_count) line_count FROM (
        SELECT COUNT(l.line_no) line_count,
            IF(COUNT(l.line_no)=0 OR SUM(l.amount)<>MAX(e.amount),1,0) bad
        FROM amazon_finance_events e LEFT JOIN amazon_finance_entries l
        ON l.scope_id=e.scope_id AND l.transaction_id=e.transaction_id"""+
        PERIOD_FILTER+" GROUP BY e.transaction_id) verified",p.params)
    row = cur.fetchone()
    if row['bad']:
        raise daily.InconsistentLedger('存在缺失或金额不一致的交易拆分，已停止汇总，请核对原始流水')
    return row['line_count'] or 0


def raw_daily(cur,p):
    """按业务日拆开关联告警和明细，供实时回退、历史初始化和增量重算共用。"""
    days,categories = {},{}
    def header(day):
        if day not in days:
            days[day] = daily.empty_day(day)
        return days[day]

    day,offsets = business_date_sql(p,'e')
    sql,params = p.filtered(f"""SELECT {day} business_day,COUNT(*) n FROM amazon_finance_events e
      {PERIOD_FILTER} AND ((e.status='DEFERRED_RELEASED' AND ({BUCKET})<>'linked')
      OR (e.status='RELEASED' AND e.deferred_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM amazon_finance_events d
        WHERE d.scope_id=e.scope_id AND d.transaction_id=e.deferred_id
        AND d.amount=e.amount AND d.currency=e.currency AND d.kind=e.kind)))""")
    cur.execute(sql+' GROUP BY business_day',offsets+params)
    for row in cur.fetchall():
        header(row['business_day'])['unmatched'] = row['n']
    if p.basis in ACCOUNT_TYPES:
        cur.execute(f"""SELECT {day} business_day,COUNT(*) n FROM amazon_finance_events e
            {PERIOD_FILTER} AND (e.account_type IS NULL OR e.account_type NOT IN %s)
            GROUP BY business_day""",offsets+p.params+(tuple(ACCOUNT_TYPES.values()),))
        for row in cur.fetchall():
            header(row['business_day'])['untyped'] = row['n']

    for row in grouped_entries(cur,p):
        day = row['business_day']
        entry = header(day)
        entry[row['bucket']] += row['n']
        if row['bucket']!='booked':
            continue
        key = day,row['category']
        if key not in categories:
            categories[key] = dict(business_day=day,category=row['category'],booked=0)
            entry['category_count'] += 1
        category = categories[key]
        category['booked'] += row['n']
        values = dict(income=row['positive'],expenses=row['negative'])
        values[financial_section(row['item_path'])] = sum(x for x in values.values() if x is not None)
        daily.add_amounts(entry,values)
        daily.add_amounts(category,values)
    return days,categories


def overview(cur,p):
    days,categories = raw_daily(cur,p)
    return daily.present(days.values(),categories.values(),p.basis in ACCOUNT_TYPES)


def paging(args):
    try:
        page = int(args.get('page',1))
        size = int(args.get('size',30))
        if not 1<=page<=10000000 or size not in (20,30,50,100):
            raise ValueError()
    except ValueError:
        raise Invalid('分页参数无效') from None
    return size,(page-1)*size


def lines(cur,p,args,export=False):
    where,values = p.filtered(BASE)
    params = list(values)
    expression = TRANSACTION_BUCKET if p.by_transaction else BUCKET
    bucket = args.get('bucket','booked')
    if bucket:
        if bucket not in ('booked','cash','linked','unknown','pending'):
            raise Invalid('无效的流水状态')
        where += ' AND ('+expression+')=%s'
        params.append(bucket)
    if args.get('category'):
        where += ' AND l.category=%s'
        params.append(args['category'])
    search = args.get('q','').strip()
    if search:
        if len(search)>150:
            raise Invalid('搜索条件过长')
        where += ' AND (e.transaction_id=%s OR e.settlement_id=%s OR e.order_id=%s OR LOCATE(%s,UPPER(e.products))>0)'
        params += [search,search,search,search.upper()]
    if args.get('direction') in ('in','out'):
        where += ' AND l.amount'+('>0' if args['direction']=='in' else '<0')
    cur.execute('SELECT COUNT(*) total,SUM(l.amount) amount'+where,params)
    result = cur.fetchone()
    size,offset = (100000,0) if export else paging(args)
    if export and result['total']>size:
        raise Invalid('导出超过十万行，请缩小日期区间')
    cur.execute("""SELECT e.transaction_id,e.posted_at,e.order_id,e.settlement_id,e.products,e.status,e.kind,e.account_type,
        l.category,l.amount,l.item_path,l.line_no,"""+expression+' bucket '+where+
        ' ORDER BY e.posted_at DESC,e.transaction_id,l.line_no LIMIT %s OFFSET %s',params+[size,offset])
    result['items'] = cur.fetchall()
    for row in result['items']:
        row['posted_at'] = p.account.local(row['posted_at'])
    return result


def detail(cur,p,key):
    sql,params = p.filtered("""SELECT raw_json FROM amazon_finance_events e WHERE scope_id=%s AND currency=%s
        AND posted_at>=%s AND posted_at<%s""")
    cur.execute(sql+' AND transaction_id=%s',params+(key,))
    row = cur.fetchone()
    if not row:
        raise Invalid('未找到该交易')
    data = json.loads(row['raw_json'])
    return {k:data.get(k) for k in ('transactionId','transactionType','transactionStatus','description',
            'postedDate','totalAmount','breakdowns','items','relatedIdentifiers')}


def settlement(cur,p,args):
    key = args.get('settlement_id')
    if not key or not any(g['settlement_id']==key for g in reconciliation(cur,p)['groups']):
        raise Invalid('该结算批次不在查询范围内')
    where = ' FROM amazon_settlement_items WHERE scope_id=%s AND currency=%s AND settlement_id=%s AND line_no>0'
    params = p.params[:2]+(key,)
    cur.execute('SELECT COUNT(*) total'+where,params)
    data = cur.fetchone()
    cur.execute('SELECT line_no,description,order_id,sku,amount'+where+' ORDER BY line_no LIMIT %s OFFSET %s',
                params+paging(args))
    data['items'] = cur.fetchall()
    return data
