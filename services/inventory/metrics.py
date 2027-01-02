"""按站点已结束自然日计算销售速度，补货预测与周转日报共享。"""
from collections import defaultdict
from datetime import timedelta
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from math import ceil

from services.business_reports import calendar
from . import repository, settings

DAY = timedelta(days=1)
WINDOWS = (7,14,30)


def sales(cur,a,start,end,sku=None,discounted=None):
    left,right = calendar.bounds(start,end,a.zone)
    condition = ' AND BINARY oi.seller_sku=BINARY %s' if sku else ''
    cur.execute("""SELECT oi.seller_sku,oi.asin,o.purchase_date,oi.quantity_shipped,oi.promotion_discount_amount
        FROM amazon_orders o JOIN amazon_order_items oi ON o.shop_id=oi.shop_id AND o.amazon_order_id=oi.amazon_order_id
        WHERE o.shop_id=%s AND o.marketplace_id=%s AND o.purchase_date>=%s AND o.purchase_date<%s
        AND o.fulfillment_channel='AFN' AND o.order_status NOT IN ('Canceled','PendingAvailability')
        AND oi.quantity_shipped>0"""+condition,
        (a.id,a.market,left,right,*([sku] if sku else [])))
    result = defaultdict(lambda:defaultdict(int))
    for r in cur.fetchall():
        key = r['seller_sku'],r['asin']
        day = calendar.purchase_day(r['purchase_date'],a.zone)
        result[key][day] += int(r['quantity_shipped'])
        if discounted is not None and r['promotion_discount_amount'] and (end-day).days<30:
            discounted.add(key)
    return result


def sales_speed(counts, mode):
    """预测使用精确比值，日均展示值的舍入不能导致多补一件或提前一天断货。"""
    if mode != 'weighted':
        n = int(mode)
        return Fraction(counts[n], n)
    return sum(Fraction(counts[n]*weight, n*10) for n,weight in zip(WINDOWS,(5,3,2)))


def calculate(row,by_day,end,p):
    counts = {n:sum(q for day,q in by_day.items() if 0<=(end-day).days<n) for n in WINDOWS}
    speed = sales_speed(counts,p['speed'])
    last = max(by_day,default=None)
    idle = (end-last).days if last else 999
    stock = row['fulfillable_quantity']
    inbound = repository.inbound(row)
    days = Decimal(stock*speed.denominator)/speed.numerator if speed else None
    coverage = days if stock else Decimal(0)
    if not stock:
        status = 'out_of_stock'
    elif row.get('new_item') and not speed:
        status = 'normal'
    elif idle>=p['idle'] or (days is not None and days>=p['slow']):
        status = 'slow'
    elif days is not None and days<=p['low']:
        status = 'warning'
    else:
        status = 'normal'
    target = settings.target(p)
    # 计划中尚未发货，不能冲减需要采购的数量。只认已发和接收中的未入库量。
    committed = row['inbound_shipped_quantity']+row['inbound_receiving_quantity']
    suggested = max(0,ceil(speed*target)-stock-committed)
    missing = bool(row.get('missing_since'))
    row.update(current_stock=stock,inbound_qty=inbound,total_available=stock+inbound,committed=committed,
               sales_7d=counts[7],sales_14d=counts[14],sales_30d=counts[30],
               avg_daily_sales=(Decimal(speed.numerator)/speed.denominator).quantize(Decimal('.000001')),last_sale_date=last,
               days_without_sale=idle,stock_status=status,urgent=status=='warning' and days<=p['urgent'],
               cover=float(coverage.quantize(Decimal('.1'),rounding=ROUND_HALF_UP)) if coverage is not None else None,
               turnover_days=int(coverage.quantize(Decimal('1'),rounding=ROUND_HALF_UP)) if coverage is not None else 9999,
               forecast_date=end+DAY+int(coverage)*DAY if coverage is not None and coverage<3650 and not missing else None,
               target=target,suggested_replenish=suggested if not missing else 0,
               speed_mode=p['speed'],sales_end=end,receiving_days=p['receiving'])
    if row.get('catalog_state','active') != 'active':
        # 历史和异常商品可以核查实物，但不按在售商品预测或发出补货建议。
        row.update(stock_status=row['catalog_state'], urgent=False, cover=None,
                   turnover_days=9999, forecast_date=None, suggested_replenish=0)
    return row


# 商品名、店铺和 SKU 匹配由工作台与历史商品目录共用。
PRODUCT_NAME = "COALESCE(NULLIF(p.product_name,''),NULLIF(p.declare_name_cn,''),i.product_name,i.seller_sku)"
CATALOG = """FROM v_inventory_classified i
    LEFT JOIN product_sales p ON p.shop_id=i.shop_id AND p.seller_sku=i.seller_sku COLLATE utf8mb4_bin AND BINARY p.seller_sku=BINARY i.seller_sku
      AND (COALESCE(p.asin,'')='' OR BINARY p.asin=i.asin)
      AND (p.status=1 OR i.catalog_state<>'active')"""


def catalog(cur,a, *, include_history=False):
    return catalog_by_scope(cur,(a.scope,),include_history=include_history)


def catalog_by_scope(cur,scopes, *, include_history=False):
    scope = '' if include_history else " AND i.catalog_state<>'history'"
    cur.execute(f"""SELECT i.shop_id,i.marketplace_id,i.seller_sku sku,i.seller_sku,i.asin,i.fn_sku,
        i.fulfillable_quantity,i.inbound_working_quantity,i.inbound_shipped_quantity,i.inbound_receiving_quantity,
        i.reserved_total,i.unfulfillable_total,i.researching_total,i.total_quantity,i.sync_time,i.missing_since,
        {PRODUCT_NAME} product_name,i.catalog_state,i.listing_issue,
        i.product_name amazon_name,i.listing_image image,i.listing_date,IF(p.status=1,p.id,NULL) product_id
        {CATALOG} WHERE i.binding_key IN %s {scope} ORDER BY i.shop_id,i.seller_sku""",(scopes,))
    return list(cur.fetchall())


def load(cur,a, *, rows=None):
    # 报表可先按授权范围批量加载商品并缩小候选集。原任务仍以完整店铺为输入。
    if rows is None:
        rows = catalog(cur,a)
    if not rows:
        return []
    policies = settings.policies(cur,a)
    end = calendar.closed_day(a.zone)
    window = max([30]+[p['idle'] for p in policies.values()])
    discounted = set()
    sold = sales(cur,a,end-(window-1)*DAY,end,discounted=discounted)
    cur.execute("""SELECT seller_sku,asin,fn_sku,COUNT(*) empty_count FROM amazon_inventory_daily
        WHERE binding_key=%s AND snapshot_date BETWEEN %s AND %s AND available=0
        GROUP BY seller_sku,asin,fn_sku""",(a.scope,end-29*DAY,end))
    empty = {(r['seller_sku'],r['asin'],r['fn_sku']):r['empty_count'] for r in cur.fetchall()}
    for r in rows:
        sku = r['sku']
        p = policies.get(sku,policies.get('',settings.DEFAULT))
        key = sku,r['asin']
        r['promo'] = key in discounted
        r['new_item'] = bool(r['listing_date'] and (end-r['listing_date'].date()).days<30)
        r['empty_days'] = empty.get((*key,r['fn_sku']),0)
        calculate(r,sold[key],end,p)
        r['custom'] = sku in policies
    return rows
