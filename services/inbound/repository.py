"""单计划事务。网络请求全部结束后再替换商品和箱明细。"""
import json
from datetime import datetime, timezone

from .client import INACTIVE


def utc(value):
    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    return dt.astimezone(timezone.utc).replace(tzinfo=None, microsecond=0)


def header(cur, shop, market, plan, *, preserve=False):
    # 同步失败时仅新建缺失的计划壳，已有计划的状态和更新时间与明细一同保留。
    updates = 'inbound_plan_id=inbound_plan_id' if preserve else (
        'name=VALUES(name),status=VALUES(status),last_updated_at=VALUES(last_updated_at)'
    )
    cur.execute(f"""
        INSERT INTO amazon_inbound_plans(shop_id,inbound_plan_id,marketplace_id,name,status,created_at,last_updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s)
        ON DUPLICATE KEY UPDATE {updates}
    """, (shop, plan['inboundPlanId'], market, plan.get('name'), plan['status'],
          utc(plan['createdAt']), utc(plan['lastUpdatedAt'])))


def units(value):
    if type(value) is not int or value < 1:
        raise ValueError('商品或箱数无效')
    return value


def item_values(item):
    if not item.get('msku'):
        raise ValueError('商品行缺少SKU')
    return (item['msku'], item.get('asin'), item.get('fnsku'), units(item['quantity']),
            item.get('expiration'), item.get('manufacturingLotCode'))


def prep_owner(item):
    owners = {step['prepOwner'] for step in item.get('prepInstructions') or [] if step.get('prepOwner')}
    return item.get('prepOwner') or ','.join(sorted(owners)) or None


def save_boxes(cur, shop, pid, sid, boxes):
    for box in boxes:
        dim, weight = box.get('dimensions') or {}, box.get('weight') or {}
        cur.execute("""
            INSERT INTO amazon_inbound_boxes(shop_id,inbound_plan_id,shipment_id,box_id,package_id,quantity,
             template_name,dimensions_height,dimensions_length,dimensions_width,dimensions_unit,weight_unit,weight_value)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (shop, pid, sid, box.get('boxId') or None, box.get('packageId'), units(box.get('quantity', 1)),
              box.get('templateName'), dim.get('height'), dim.get('length'), dim.get('width'), dim.get('unitOfMeasurement'),
              weight.get('unit'), weight.get('value')))
        key = cur.lastrowid
        cur.executemany("""
            INSERT INTO amazon_inbound_box_items(box_row_id,sku,asin,fnsku,quantity,expiration,lot_code,label_owner,prep_owner)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, [(key, *item_values(i), i.get('labelOwner'), prep_owner(i)) for i in box.get('items') or []])


def save_shipment(cur, shop, market, pid, detail, items, boxes):
    sid = detail['shipmentId']
    if detail['status'] in INACTIVE and not boxes:
        cur.execute("""UPDATE amazon_inbound_shipments SET status=%s,sync_time=UTC_TIMESTAMP()
                       WHERE shop_id=%s AND inbound_plan_id=%s AND shipment_id=%s""",
                    (detail['status'], shop, pid, sid))
        if cur.rowcount:
            return
        cur.execute("""SELECT 1 FROM amazon_inbound_shipments WHERE shop_id=%s AND inbound_plan_id=%s AND shipment_id=%s""",
                    (shop, pid, sid))
        if cur.fetchone():
            return
    else:
        cur.execute("""DELETE FROM amazon_inbound_shipments WHERE shop_id=%s AND inbound_plan_id=%s AND shipment_id=%s""",
                    (shop, pid, sid))
    dest, src = detail.get('destination') or {}, detail.get('source') or {}
    extra = (dest.get('address'), src.get('address'), detail.get('selectedDeliveryWindow'),
             detail.get('trackingDetails'), detail.get('dates'))
    cur.execute("""
        INSERT INTO amazon_inbound_shipments(shop_id,inbound_plan_id,shipment_id,status,shipment_confirmation_id,
          amazon_reference_id,name,destination_warehouse_id,destination_type,source_type,placement_option_id,
          selected_transportation_option_id,destination_address_json,source_address_json,
          selected_delivery_window_json,tracking_details_json,dates_json,sync_time)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP())
    """, (shop, pid, sid, detail['status'], detail.get('shipmentConfirmationId') or None,
          detail.get('amazonReferenceId'), detail.get('name'), dest.get('warehouseId'), dest.get('destinationType'),
          src.get('sourceType'), detail.get('placementOptionId'), detail.get('selectedTransportationOptionId'),
          *(json.dumps(v, ensure_ascii=False) if v is not None else None for v in extra)))
    if dest.get('warehouseId'):
        cur.execute("""INSERT INTO fba_warehouses(warehouse_id,marketplace_id,sync_time) VALUES(%s,%s,NOW())
                     ON DUPLICATE KEY UPDATE sync_time=NOW()""", (dest['warehouseId'], market))
    cur.executemany("""
        INSERT INTO amazon_inbound_shipment_items(shop_id,shipment_id,sku,asin,fnsku,quantity,expiration,lot_code)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
    """, [(shop, sid, *item_values(i)) for i in items])
    save_boxes(cur, shop, pid, sid, boxes)


def replace_snapshot(cur, shop, market, plan, items, shipments, boxes):
    pid = plan['inboundPlanId']
    header(cur, shop, market, plan)
    if plan['status'] != 'VOIDED':
        if not items:
            # 空草稿可以正常同步，不能用空返回清掉已经核实的计划。
            cur.execute("""SELECT 1 FROM amazon_inbound_plan_items
                           WHERE shop_id=%s AND inbound_plan_id=%s LIMIT 1""", (shop, pid))
            if cur.fetchone() or shipments or boxes:
                raise ValueError('已存在商品的计划返回空明细')
        cur.execute("""
            SELECT s.shipment_id,s.shipment_confirmation_id,
                   (SELECT COUNT(*) FROM amazon_inbound_box_items i JOIN amazon_inbound_boxes b ON i.box_row_id=b.id
                    WHERE b.shop_id=s.shop_id AND b.shipment_id=s.shipment_id) packed
            FROM amazon_inbound_shipments s WHERE s.shop_id=%s AND s.inbound_plan_id=%s
              AND s.status NOT IN ('DELETED','CANCELLED','ABANDONED')
        """, (shop, pid))
        old = {r['shipment_id']: r for r in cur.fetchall()}
        ids = {s['shipmentId'] for s, _, _ in shipments}
        if len(ids) != len(shipments) or old.keys() - ids:
            raise ValueError('货件清单缺失或重复')
    else:
        old = {}
    if items:
        cur.execute('DELETE FROM amazon_inbound_plan_items WHERE shop_id=%s AND inbound_plan_id=%s', (shop, pid))
        cur.executemany("""
            INSERT INTO amazon_inbound_plan_items(shop_id,inbound_plan_id,sku,asin,fnsku,quantity,expiration,lot_code)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
        """, [(shop, pid, *item_values(i)) for i in items])
    cur.execute('DELETE FROM amazon_inbound_boxes WHERE shop_id=%s AND inbound_plan_id=%s AND shipment_id IS NULL', (shop, pid))
    save_boxes(cur, shop, pid, None, boxes)
    for detail, allocated, packed in shipments:
        prior = old.get(detail['shipmentId'])
        if prior and detail['status'] not in INACTIVE:
            if prior['shipment_confirmation_id'] and not detail.get('shipmentConfirmationId'):
                raise ValueError('已确认货件缺少确认号')
            if prior['packed'] and (not packed or not all(b.get('items') for b in packed)):
                raise ValueError('已装箱货件缺少明细')
        save_shipment(cur, shop, market, pid, detail, allocated, packed)
    cur.execute("""UPDATE amazon_inbound_plans SET sync_time=UTC_TIMESTAMP(),sync_error=NULL
                   WHERE shop_id=%s AND inbound_plan_id=%s""", (shop, pid))
