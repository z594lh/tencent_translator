"""仅用同店、同站、可对应在途数量的货件模拟供应缺口，不把预约当成已入库。"""
from collections import defaultdict
from datetime import timedelta
from math import ceil
import json

from .client import instant
from .metrics import WINDOWS, sales_speed


def shipments(cur,a,sku=None):
    where = ' AND BINARY k.sku=BINARY %s' if sku else " AND s.status IN ('SHIPPED','IN_TRANSIT')"
    cur.execute("""SELECT k.sku,k.asin,k.quantity,s.status,s.destination_warehouse_id warehouse,
        s.shipment_confirmation_id shipment,s.name,s.selected_delivery_window_json window_json,
        s.sync_time,p.sync_error,p.status plan_status
        FROM v_inbound_shipment_skus k
        JOIN amazon_inbound_shipments s ON s.shop_id=k.shop_id AND s.shipment_id=k.shipment_id
        JOIN amazon_inbound_plans p ON p.shop_id=s.shop_id AND p.inbound_plan_id=s.inbound_plan_id
        WHERE k.shop_id=%s AND BINARY p.marketplace_id=%s"""+where+" ORDER BY p.created_at DESC,s.shipment_id",
        (a.id,a.market,*([sku] if sku else [])))
    result = defaultdict(list)
    for row in cur.fetchall():
        window = row.pop('window_json')
        try:
            row['window_end'] = a.local(instant(json.loads(window or '{}')['endDate'])).date()
        except (KeyError,TypeError,ValueError):
            row['window_end'] = None
        row['valid'] = not row.pop('sync_error') and row['plan_status']!='VOIDED'
        result[row['sku']].append(row)
    return result


def estimate(r,shipments):
    r.update(gap=None,arrival=None,eta_state='无在途')
    if not r['committed']:
        return
    r['eta_state'] = '到货待确认'
    if r['missing_since'] or r['inbound_receiving_quantity'] or not shipments:
        return
    if sum(s['quantity'] or 0 for s in shipments)!=r['committed']:
        return
    today = r['sales_end'] + timedelta(days=1)
    deliveries = defaultdict(int)
    for s in shipments:
        if (not s['valid'] or s['asin']!=r['asin'] or not s['quantity'] or not s['window_end']
                or s['window_end']<today or s['status'] not in ('SHIPPED','IN_TRANSIT')):
            return
        deliveries[s['window_end']+timedelta(days=r['receiving_days'])] += s['quantity']
    r.update(eta_state='按预约估算',arrival=min(deliveries))
    if r['avg_daily_sales']:
        # 各批到货前累计需求减去已能供货的数量，取最大缺口避免重复累计。
        speed = sales_speed({n:r[f'sales_{n}d'] for n in WINDOWS},r['speed_mode'])
        stock,gap = r['current_stock'],0
        for day,qty in sorted(deliveries.items()):
            gap = max(gap,speed*(day-today).days-stock)
            stock += qty
        r['gap'] = ceil(gap)
