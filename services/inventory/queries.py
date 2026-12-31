"""库存工作台。先筛选并全局排序，分页后再返回展示字段。"""
from services.permissions.shop_scope import current as shop_scope
from collections import Counter, defaultdict
from heapq import nsmallest, nlargest
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP

from services.listing_performance import ownership_repository
from services.inventory.decisions import attach_decisions
from . import metrics, replenishment, snapshots, settings, repository

SORTS = {'unit_cost','last_sale_date','current_stock','inbound_qty','reserved_total','unfulfillable_total','sales_7d','sales_14d',
         'sales_30d','avg_daily_sales','cover','total_quantity','total_available','committed','suggested_replenish',
         'target','arrival','forecast_date','gap','inventory_value','excess','aged_fee','age_date',
         'inbound_working_quantity','inbound_receiving_quantity','inbound_shipped_quantity',
         'researching_total','product_name','sku','sync_time','days_without_sale',
         *(band[0] for band in snapshots.AGE_BANDS)}
PRIORITY = {'exception':-2,'out_of_stock':0,'warning':1,'slow':2,'normal':3,'history':4}
REPORT_FIELDS = ('shop_id','shop_name','marketplace_id','sku','asin','product_name','current_stock','inbound_qty','total_available',
                 'avg_daily_sales','sales_7d','sales_30d','cover','stock_status','last_sale_date','days_without_sale',
                 'suggested_replenish','unit_cost','inventory_value','cost_time')


def status(cur,a):
    cur.execute("""SELECT id,mode,status,started_at,finished_at,pages,item_count,missing_count,error_message
        FROM amazon_inventory_sync_runs WHERE binding_key=%s ORDER BY id DESC LIMIT 1""",(a.scope,))
    latest = cur.fetchone()
    cur.execute("""SELECT finished_at FROM amazon_inventory_sync_runs WHERE binding_key=%s
        AND status='success' AND mode='full' ORDER BY id DESC LIMIT 1""",(a.scope,))
    success = cur.fetchone()
    return dict(latest=latest,full_at=success['finished_at'] if success else None,zone=a.zone.key)


def history_directory(cur,scopes,args,page,size):
    """历史侧栏只读一页身份信息，不随翻页扫描订单或计算全店周转。"""
    state = args.get('status') or 'all'
    predicates = {'all':"i.catalog_state<>'history'",'history':"i.catalog_state='history'",
                  'exception':"i.catalog_state='exception'"}
    if state not in predicates:
        raise ValueError('请选择当前商品、异常库存或历史商品')
    where = ' WHERE i.binding_key IN %s'
    params = [scopes]
    for field in ('asin','seller_sku'):
        if args.get(field):
            where += f' AND BINARY i.{field}=%s'
            params.append(args[field])
    word = args.get('keyword','').strip()
    if word:
        fields = ('i.seller_sku','i.asin','i.fn_sku','i.product_name',metrics.PRODUCT_NAME)
        where += ' AND ('+' OR '.join(f'LOCATE(LOWER(%s),LOWER({k}))>0' for k in fields)+')'
        params.extend([word]*len(fields))
    cur.execute(f"""SELECT i.catalog_state,COUNT(*) n {metrics.CATALOG}
        {where} GROUP BY i.catalog_state""",params)
    counts = Counter({row['catalog_state']:row['n'] for row in cur.fetchall()})
    counts['all'] = counts['active']+counts['exception']
    cur.execute(f"""SELECT i.shop_id,i.marketplace_id,i.seller_sku sku,i.asin,i.catalog_state,i.listing_issue,i.missing_since,
        {metrics.PRODUCT_NAME} product_name {metrics.CATALOG} {where} AND {predicates[state]}
        ORDER BY (i.catalog_state='exception') DESC,i.seller_sku,i.shop_id LIMIT %s OFFSET %s""",
        (*params,size,(page-1)*size))
    return dict(list=list(cur.fetchall()),total=counts[state],page=page,page_size=size,
                counts=dict(counts))


def _params(args):
    page, size = int(args.get('page',1)), int(args.get('page_size',20))
    sort = args.get('sort')
    if page<1 or not 1<=size<=100 or (sort and sort not in SORTS):
        raise ValueError('库存分页或排序无效')
    return page,size


def _page(rows,args,default_order):
    page,size = _params(args)
    sort = args.get('sort')
    descending = bool(sort and args.get('direction')=='desc')
    def order(row):
        if not sort:
            return default_order(row)
        value = row.get(sort)
        return (value is not None if descending else value is None, value)
    # 动态补货、库存状态必须先计算，浅分页只选前 N 行，保持相同排序值的原始顺序。
    limit = page*size
    if limit*4 < len(rows):
        top = (nlargest if descending else nsmallest)(limit, rows, key=order)
    else:
        rows.sort(key=order, reverse=descending)
        top = rows
    result = top[(page-1)*size:limit]
    for r in result:
        for k in ('amazon_name','product_id','listing_date','receiving_days'):
            r.pop(k,None)
    return dict(list=result,total=len(rows),page=page,page_size=size)


def _matches(r,args, *, inventory=True):
    word = args.get('keyword','').strip().casefold()
    if any(args.get(k) and r[k]!=args[k] for k in ('seller_sku','asin')):
        return False
    fields = ('sku','asin','product_name')
    if inventory:
        fields += ('fn_sku','amazon_name')
    return not word or any(word in str(r.get(k) or '').casefold() for k in fields)


def overview(cur,a,args):
    """只查库存实物和归属，不依赖订单、成本或销售策略。"""
    page,size = _params(args)
    view = args.get('view','overview')
    shops,skipped = ({a.id:a},[]) if a else repository.workspace_accounts(cur)
    scopes = tuple(shop.scope for shop in shops.values()) or (None,)
    if view=='history':
        result = history_directory(cur,scopes,args,page,size)
    elif view=='overview':
        result = _stock_page(cur,scopes,args)
    else:
        raise ValueError('库存视图无效')
    for row in result['list']:
        shop = shops[row['shop_id']]
        row.update(shop_name=shop.name,zone=shop.zone.key)
    if a:
        result.update(status(cur,a))
    else:
        result.update(shops=_sync_states(cur,shops,scopes),skipped=skipped)
    return result


def _sync_states(cur,shops,scopes):
    """跨店只读取各自最近一次任务和最近一次全量成功时间。"""
    cur.execute("""SELECT r.binding_key,r.status,r.error_message,x.full_at
        FROM amazon_inventory_sync_runs r JOIN (
            SELECT binding_key,MAX(id) last_id,
                MAX(CASE WHEN status='success' AND mode='full' THEN finished_at END) full_at
            FROM amazon_inventory_sync_runs WHERE binding_key IN %s GROUP BY binding_key
        ) x ON x.last_id=r.id""",(scopes,))
    states = {r.pop('binding_key'):r for r in cur.fetchall()}
    return [dict(shop_id=a.id,shop_name=a.name,marketplace_id=a.market,
                 **states.get(a.scope,{})) for a in shops.values()]


def _stock_page(cur,scopes,args):
    rows = metrics.catalog_by_scope(cur,scopes,include_history=True)
    now = datetime.utcnow()
    for start in range(0,len(rows),500):
        ownership_repository.attach(cur,rows[start:start+500],now)
    owners,base,historical = {},[],[]
    for r in rows:
        owner = r.pop('ownership')['current'] or {}
        uid = str(owner.get('owner_user_id') or 0)
        r['owner'] = owners[uid] = owner.get('owner_name') or '未分配'
        if (args.get('owner') and uid!=args['owner']) or not _matches(r,args):
            continue
        r.update(current_stock=r['fulfillable_quantity'],inbound_qty=repository.inbound(r))
        r['stock_status'] = 'missing' if r['missing_since'] else r['catalog_state']
        (historical if r['catalog_state']=='history' else base).append(r)
    valid = [r for r in base if not r['missing_since']]
    fields = ('current_stock','inbound_qty','reserved_total','unfulfillable_total','researching_total','total_quantity')
    totals = {k:sum(r[k] or 0 for r in valid) for k in fields}
    counts = dict(all=len(base),missing=len(base)-len(valid),history=len(historical),
                  exception=sum(r['catalog_state']=='exception' for r in base))
    state = args.get('status','all')
    if state=='history':
        base = historical
    elif state=='exception':
        base = [r for r in base if r['catalog_state']=='exception']
    elif state=='missing':
        base = [r for r in base if r['missing_since']]
    flag = args.get('filter')
    if flag in fields:
        base = [r for r in base if not r['missing_since'] and (r[flag] or 0)>0]
    elif flag=='zero':
        base = [r for r in base if not r['missing_since'] and r['current_stock']==0]
    result = _page(base,args,lambda r:(r['catalog_state']!='exception',not r['missing_since'],-r['current_stock'],r['sku'],r['shop_id']))
    return dict(**result,counts=counts,totals=totals,owners=owners)


def _analysis_rows(cur,a,view,candidates):
    rows = metrics.load(cur,a,rows=candidates)
    if not rows:
        return []
    cur.execute("""SELECT sku,asin,unit_cost,updated_at FROM v_inventory_turnover
        WHERE binding_key=%s AND cost_complete=1""",(a.scope,))
    costs = {(v['sku'],v['asin']):v for v in cur.fetchall()}
    sources = snapshots.health(cur,a) if view=='age' else {}
    orders = replenishment.shipments(cur,a) if view=='replenishment' else {}
    for r in rows:
        if r['missing_since']:
            continue
        r['shop_name'] = a.name
        r['zone'] = a.zone.key
        cost = costs.get((r['sku'],r['asin']))
        if cost and r['product_id']:
            r['unit_cost'] = cost['unit_cost']
            # 与周转表逐 SKU 的美元金额精度一致，汇总与展示的明细可直接核对。
            r['inventory_value'] = (cost['unit_cost']*r['current_stock']).quantize(Decimal('.01'),rounding=ROUND_HALF_UP)
            r['cost_time'] = cost['updated_at']
        if view=='age':
            snapshots.attach_age(r,sources)
        if r['catalog_state']!='active':
            r.update(suggested_replenish=None,target=None,eta_state='—')
        elif view=='replenishment':
            replenishment.estimate(r,orders[r['sku']])
        if r['last_sale_date'] is None:
            # 999 是策略内部的无销量标记，不能作为真实天数展示。
            r['days_without_sale'] = None
    return rows


def analysis(cur,sid,args,inventory):
    """报表以同一查询时点计算列表、汇总和分布。跨店只合计件数及美元货值。"""
    _params(args)
    view = args.get('view','turnover')
    if view not in ('turnover','age','replenishment'):
        raise ValueError('库存周转视图无效')
    if not inventory and (view!='turnover' or (args.get('sort') and args['sort'] not in REPORT_FIELDS)):
        raise ValueError('仅支持周转报表字段')
    if sid:
        shop_scope().require(sid)
        shops,skipped = {sid:repository.account(cur,sid)},[]
    else:
        shops,skipped = repository.workspace_accounts(cur)
    scopes = tuple(a.scope for a in shops.values()) or (None,)
    rows,stale = [],list(skipped)
    for state in _sync_states(cur,shops,scopes):
        if (not state.get('full_at') or (datetime.utcnow()-state['full_at']).total_seconds()>10800
                or state.get('status')=='failed'):
            stale.append(state['shop_name'])
    candidates = defaultdict(list)
    for row in metrics.catalog_by_scope(cur,scopes):
        if _matches(row,args,inventory=inventory):
            candidates[row['shop_id']].append(row)
    for shop in sorted(candidates):
        rows.extend(_analysis_rows(cur,shops[shop],view,candidates[shop]))
    valid = [r for r in rows if not r['missing_since']]
    counts = Counter(r['stock_status'] for r in valid)
    counts.update(all=len(valid),missing=len(rows)-len(valid))
    totals = dict(available=sum(r['current_stock'] for r in valid),
                  value=sum((r.get('inventory_value',0) for r in valid),Decimal(0)).quantize(Decimal('.01'),rounding=ROUND_HALF_UP),
                  unpriced=sum(1 for r in valid if r['current_stock'] and 'inventory_value' not in r),
                  suggested=sum(r['suggested_replenish'] or 0 for r in valid))
    # 迁移后首次重算前，旧周转结果没有可靠的单位成本；不能显示为零货值。
    if totals['unpriced'] and not any(r['current_stock'] and 'inventory_value' in r for r in valid):
        totals['value'] = None
    distribution = Counter()
    for r in valid:
        days = r['cover']
        if r['stock_status']=='exception':
            bucket = '异常库存'
        elif not r['current_stock']:
            bucket = '已断货'
        elif days is None:
            bucket = '无销量'
        else:
            bucket = next((label for n,label in ((7,'≤7天'),(30,'7–30天'),(60,'30–60天'),(90,'60–90天'))
                           if days<=n),'超过90天')
        distribution[bucket]+=1
    state = args.get('status','all')
    base = [r for r in valid if state=='all' or r['stock_status']==state]
    flag = args.get('filter')
    if flag=='idle':
        base = [r for r in base if not r['sales_30d']]
    elif flag in ('over180','over270','excess','aged_fee','suggested_replenish','gap','inventory_value'):
        base = [r for r in base if (r.get(flag) or 0)>0]
    result = _page(base,args,lambda r:(PRIORITY[r['stock_status']],r['cover'] or 0,r['shop_id'],r['sku']))
    if not inventory:
        # 仅有报表权限时，只返回原周转报表范围的指标。
        result['list'] = [{k:r.get(k) for k in REPORT_FIELDS} for r in result['list']]
    return dict(**result,counts=dict(counts),totals=totals,distribution=dict(distribution),stale_shops=stale,
                can_generate_all=shop_scope().admin,
                sales_dates=sorted({r['sales_end'] for r in valid}),
                cost_dates=sorted({r['cost_time'].date() for r in valid if r.get('cost_time')}))


def detail(cur,a,args,financial):
    sku = args.get('sku')
    part = args.get('part')
    if part=='policy':
        return settings.get(cur,a,sku or '')
    cur.execute('SELECT * FROM v_inventory_classified WHERE binding_key=%s AND seller_sku=%s',(a.scope,sku))
    r = cur.fetchone()
    if not r:
        raise ValueError('本店没有此商品库存')
    if part=='stock':
        r.pop('binding_key')
        return r
    if part=='shipments':
        return [s for s in replenishment.shipments(cur,a,sku).get(sku,[]) if s['asin']==r['asin']]
    if part=='history':
        return snapshots.history(cur,a,r,int(args.get('span',90)),args.get('start'),args.get('end'))
    if part=='age':
        info = dict(sku=sku,asin=r['asin'],fn_sku=r['fn_sku'],shop_id=a.id,stock=r['fulfillable_quantity'])
        snapshots.attach_age(info,snapshots.health(cur,a,sku))
        if financial and not r['missing_since'] and r['catalog_state']=='active':
            attach_decisions(cur,[info])
        if not financial:
            info.pop('aged_fee',None)
        return info
    raise ValueError('详情类型无效')
