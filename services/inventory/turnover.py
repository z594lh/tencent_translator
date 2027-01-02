"""库存周转日报保留原有输出列，复用库存管理的销量和风险规则。"""
from decimal import Decimal, ROUND_HALF_UP
from services.costing.profit import get_unit_costs, get_exchange_rate
from . import metrics, repository

FIELDS = ('sku','asin','product_name','current_stock','inbound_qty','total_available','avg_daily_sales',
          'sales_7d','sales_30d','turnover_days','stock_status','last_sale_date','days_without_sale',
          'suggested_replenish','unit_cost','inventory_value','cost_complete')


def rebuild(sid):
    with repository.session(sid,write=True) as (_,cur,a):
        rows = [r for r in metrics.load(cur,a) if not r['missing_since']]
        # 先准备数据，缩短报表表锁定时间。异常由外层事务回滚。
        if not rows:
            cur.execute('DELETE FROM inventory_turnover WHERE shop_id=%s',(sid,))
            return 0,[]
        rate = get_exchange_rate(cur)
        warnings = []
        for r in rows:
            cost = get_unit_costs(cur,r['sku'],rate,shop_id=sid) if r['product_id'] else None
            complete = (cost and cost.sources.get('purchase_cost')=='product_listing_bindings.purchase_cost'
                        and 'note' not in cost.sources['headway'])
            unit = cost.purchase_cost_usd+cost.headway_cost_usd if cost else Decimal(0)
            unit = unit.quantize(Decimal(".00000001"),rounding=ROUND_HALF_UP)
            r.update(unit_cost=unit,inventory_value=unit*r['current_stock'],cost_complete=int(bool(complete)))
            if r['stock_status'] in ('out_of_stock','warning') and r['avg_daily_sales']>0:
                warnings.append(dict(r, shop_name=a.name, market=a.market, binding_key=a.scope))
        cur.execute('DELETE FROM inventory_turnover WHERE shop_id=%s',(sid,))
        columns = ','.join(FIELDS)
        values = ','.join(['%s']*(len(FIELDS)+2))
        cur.executemany(f'INSERT INTO inventory_turnover(shop_id,binding_key,{columns}) VALUES ({values})',
                        [(sid,a.scope,*(row[k] for k in FIELDS)) for row in rows])
        return len(rows),warnings
