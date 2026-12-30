"""运单、发票、箱唛及头程的公共货件匹配规则。"""
from services.permissions.shop_scope import current as shop_scope
from contextlib import closing

from core.database import get_db_connection

# 运单只有确认号，遇到跨店同号不得猜测归属。调用方别名固定为 s、p。
VALID = """p.status NOT IN ('CANCELLED','DELETED','ABANDONED','VOIDED')
 AND s.status NOT IN ('CANCELLED','DELETED','ABANDONED','UNCONFIRMED')
 AND s.shipment_confirmation_id IS NOT NULL"""
UNAMBIGUOUS = """NOT EXISTS (SELECT 1 FROM amazon_inbound_shipments conflict
 WHERE conflict.shipment_confirmation_id=s.shipment_confirmation_id AND conflict.shop_id<>s.shop_id)"""


def latest_waybill(cursor, sku, shop_id):
    """从实装行定位运单，避免扫描所有货件的聚合视图。"""
    if shop_id is None:
        cursor.execute(f"""
            SELECT DISTINCT s.shop_id
            FROM amazon_inbound_box_items i
            JOIN amazon_inbound_boxes b ON b.id=i.box_row_id
            JOIN amazon_inbound_shipments s ON s.shop_id=b.shop_id AND s.shipment_id=b.shipment_id
            JOIN amazon_inbound_plans p ON p.shop_id=s.shop_id AND p.inbound_plan_id=s.inbound_plan_id
            WHERE i.sku=%s AND {shop_scope().condition('s.shop_id')} AND {VALID} LIMIT 2
        """, (sku,))
        shops = cursor.fetchall()
        if len(shops) > 1:
            raise ValueError('此 SKU 关联多个店铺，请选择店铺后计算头程')
        if not shops:
            return None
        shop_id = shops[0]['shop_id']
    cursor.execute(_waybill_query(), (sku, shop_id))
    return cursor.fetchone()


def _waybill_query(batch=False):
    key = 'i.sku,' if batch else ''
    exact = 'AND BINARY i.sku=BINARY %s' if batch else ''
    return f"""
        SELECT {key}s.shop_id,s.shipment_id,s.shipment_confirmation_id,w.id waybill_id,
               w.total_cost_cny,w.total_weight_kg,SUM(i.quantity*b.quantity) packed
        FROM amazon_inbound_box_items i
        JOIN amazon_inbound_boxes b ON b.id=i.box_row_id
        JOIN amazon_inbound_shipments s ON s.shop_id=b.shop_id AND s.shipment_id=b.shipment_id
        JOIN amazon_inbound_plans p ON p.shop_id=s.shop_id AND p.inbound_plan_id=s.inbound_plan_id
        JOIN logistics_waybills w ON w.shipment_id=s.shipment_confirmation_id
        WHERE i.sku=%s {exact} AND s.shop_id=%s AND {VALID} AND {UNAMBIGUOUS}
        GROUP BY {key}s.shop_id,s.shipment_id,s.shipment_confirmation_id,w.id,w.total_cost_cny,w.total_weight_kg,w.created_at
        ORDER BY w.created_at DESC,s.shipment_confirmation_id ASC,w.id DESC LIMIT 1
    """


def latest_waybills(cursor, shop_id, skus):
    """批量取得当前页精确 SKU 的最新运单，复用单笔排序和冲突规则。"""
    if not skus:
        return {}
    statement = _waybill_query(batch=True)
    cursor.execute(' UNION ALL '.join(['(' + statement + ')'] * len(skus)),
                   [v for sku in skus for v in (sku, sku, shop_id)])
    return {r['sku']: r for r in cursor.fetchall()}


def shipments_for_plan(shop_id, inbound_plan_id):
    with closing(get_db_connection()) as conn, conn.cursor() as cursor:
        cursor.execute(f"""
            SELECT s.shipment_id,s.shipment_confirmation_id FROM amazon_inbound_shipments s
            JOIN amazon_inbound_plans p USING(shop_id,inbound_plan_id)
            WHERE s.shop_id=%s AND s.inbound_plan_id=%s AND {VALID} ORDER BY s.shipment_id
        """, (shop_id, inbound_plan_id))
        return cursor.fetchall()


def label_boxes(shop_id, shipment_id):
    with closing(get_db_connection()) as conn, conn.cursor() as cursor:
        cursor.execute(f"""
            SELECT b.box_id FROM amazon_inbound_boxes b
            JOIN amazon_inbound_shipments s USING(shop_id,inbound_plan_id,shipment_id)
            JOIN amazon_inbound_plans p USING(shop_id,inbound_plan_id)
            WHERE s.shop_id=%s AND s.shipment_confirmation_id=%s AND {VALID}
            ORDER BY b.box_id
        """, (shop_id, shipment_id))
        rows = cursor.fetchall()
        return [r['box_id'] for r in rows] if all(r['box_id'] for r in rows) else []


def waybill_items(cursor, shipment_ids):
    by_number = {}
    if shipment_ids:
        slots = ','.join(['%s'] * len(shipment_ids))
        cursor.execute(f"""
            SELECT s.shipment_confirmation_id, a.sku seller_sku, a.name_cn product_name,
                   COALESCE(a.packed_quantity,a.allocated_quantity) quantity
            FROM amazon_inbound_shipments s JOIN v_inbound_shipment_skus a USING(shop_id,shipment_id)
            JOIN amazon_inbound_plans p ON p.shop_id=s.shop_id AND p.inbound_plan_id=s.inbound_plan_id
            WHERE s.shipment_confirmation_id IN ({slots}) AND {shop_scope().condition('s.shop_id')} AND {VALID} AND {UNAMBIGUOUS}
            ORDER BY a.sku
        """, tuple(shipment_ids))
        for item in cursor.fetchall():
            item['quantity'] = int(item['quantity'])
            by_number.setdefault(item.pop('shipment_confirmation_id'), []).append(item)
    return by_number
