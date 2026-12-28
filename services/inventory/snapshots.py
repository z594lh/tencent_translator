"""健康报告只作历史补充，库龄时点和库存时点分开。"""
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal
import json

from services.business_reports.calendar import closed_day
from services.storage_fees.workspace import AGE_BANDS, band_value


def health(cur,a,sku=None):
    cur.execute("""SELECT r.sku,r.fnsku,r.asin,r.currency,r.payload,r.record_date,b.snapshot_date,b.kind
        FROM fba_storage_analysis_batches b JOIN fba_storage_analysis_rows r ON r.batch_id=b.id
        WHERE b.shop_id=%s AND b.marketplace_id=%s AND b.region=%s AND b.credential_group_id=%s
          AND b.kind='health' AND b.data_at IS NOT NULL""" + (' AND BINARY r.sku=BINARY %s' if sku else ''),
        (a.id,a.market,a.region,a.credential,*([sku] if sku else [])))
    groups = defaultdict(list)
    for row in cur.fetchall():
        groups[row['sku'],row['asin'],row['fnsku']].append(row)
    return {k:v[0] for k,v in groups.items() if len(v)==1}


def attach_age(r,sources):
    source = sources.get((r['sku'],r['asin'],r['fn_sku']))
    if not source:
        return
    p = json.loads(source['payload'])
    buckets = p.get('age_buckets',[])
    if p.get('age_snapshot_date'):
        for code,_,left,right in AGE_BANDS:
            r[code] = band_value(buckets,left,right)
        r['over180'] = band_value(buckets,181,10**9)
        r['over270'] = band_value(buckets,271,10**9)
    fees = p.get('estimated_aged',[])
    amounts = [Decimal(x['amount']) for x in fees if x.get('amount') is not None]
    if (not amounts or len({x['tier'] for x in fees})!=len(fees)
            or any(x.get('amount') is None and Decimal(x.get('quantity') or 0)>0 for x in fees)):
        total = None
    else:
        total = sum(amounts)
    r.update(age_date=p.get('age_snapshot_date'),health_date=source['snapshot_date'],
             excess=int(p['excess_quantity']) if p.get('excess_quantity') is not None else None,
             recommended=p.get('amazon_recommended_action'),aged_fee=total if source['currency'] else None,
             currency=source['currency'])


def history(cur,a,row,span,start=None,end=None):
    today = closed_day(a.zone)+timedelta(days=1)
    if start or end:
        if not start or not end:
            raise ValueError('请选择完整的历史区间')
        start,last = date.fromisoformat(start),date.fromisoformat(end)
        span = (last-start).days+1
        if last>today or not 1<=span<=366:
            raise ValueError('历史区间最长 366 天，不能超过站点当天')
    else:
        if span not in (30,90,180):
            raise ValueError('历史范围不合法')
        last = today
        start = last-timedelta(days=span-1)
    sku = row['seller_sku']
    by_day = {}
    stock = health(cur,a,sku).get((sku,row['asin'],row['fn_sku']))
    if stock and stock['snapshot_date'] and start<=stock['snapshot_date']<=last:
        p = json.loads(stock['payload'])
        by_day[stock['snapshot_date']] = dict(source='健康报告',available=p.get('available'),
            inbound=p.get('inbound_quantity'),reserved=p.get('reserved_quantity'),unsellable=p.get('unfulfillable'))
    cur.execute("""SELECT snapshot_date,available,inbound,reserved,unsellable,observed_at
        FROM amazon_inventory_daily WHERE binding_key=%s AND seller_sku=%s AND asin=%s AND fn_sku=%s
        AND snapshot_date BETWEEN %s AND %s""",(a.scope,sku,row['asin'],row['fn_sku'],start,last))
    for item in cur.fetchall():
        by_day[item['snapshot_date']] = dict(item,source='库存同步')
    data,prev = [],None
    for offset in range(span):
        day = start+timedelta(days=offset)
        value = by_day.get(day,{})
        current = int(value['available']) if value.get('available') is not None else None
        change = current-prev if prev is not None and current is not None else None
        data.append(dict(value,day=day,available=current,change=change))
        prev = current
    return data
