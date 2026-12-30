"""仓库、货件和入库计划选项。"""
from services.permissions.shop_scope import current as shop_scope
from services.inbound.shipping import VALID, UNAMBIGUOUS
from core.database import get_db_connection


def option_amazon_warehouses(query_args):
    try:
        shop_id = query_args.get('shop_id', '').strip()
        if not shop_id:
            return ({"status": "error", "message": "请提供 shop_id"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                if shop_id == 'all':
                    cursor.execute(f"""
                        SELECT DISTINCT s.destination_warehouse_id warehouse_id
                        FROM amazon_inbound_shipments s
                        JOIN amazon_inbound_plans p USING(shop_id,inbound_plan_id)
                        JOIN amazon_shops a ON a.id=s.shop_id AND a.status=1 AND BINARY a.marketplace_id=p.marketplace_id
                        WHERE {shop_scope().condition('s.shop_id')} AND s.destination_warehouse_id<>'' ORDER BY warehouse_id
                    """)
                    return {"status": "success", "data": cursor.fetchall()}
                cursor.execute("""
                    SELECT warehouse_id FROM fba_warehouses
                    WHERE shop_id = %s ORDER BY sync_time DESC
                """, (shop_id,))
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def option_amazon_shipments():
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT s.shop_id,s.shipment_confirmation_id shipment_id,s.inbound_plan_id,
                           s.name shipment_name,s.status shipment_status,
                           s.destination_warehouse_id destination_fulfillment_center_id
                    FROM amazon_inbound_shipments s JOIN amazon_inbound_plans p USING(shop_id,inbound_plan_id)
                    WHERE {shop_scope().condition('s.shop_id')} AND {VALID} AND {UNAMBIGUOUS}
                    ORDER BY p.created_at DESC,s.shipment_confirmation_id
                """)
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def option_amazon_inbound_plans(query_args):
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT p.shop_id,p.inbound_plan_id,p.name
                    FROM amazon_inbound_plans p
                    WHERE p.shop_id=%s AND EXISTS (
                        SELECT 1 FROM amazon_inbound_shipments s
                        WHERE s.shop_id=p.shop_id AND s.inbound_plan_id=p.inbound_plan_id AND {VALID})
                    ORDER BY p.created_at DESC,p.inbound_plan_id
                """, (query_args.get("shop_id", type=int),))
                return ({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500
