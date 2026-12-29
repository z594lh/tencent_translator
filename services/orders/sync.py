"""订单和明细的增量及指定范围同步。"""
import time
from services.incident_center import report
from services.shops.clients import get_sp_api_client
from services.notifications.events import fire
from services.orders.repository import sync_orders_to_db, sync_order_items_to_db


def _sync_orders(shop_id, created_after=None, created_before=None, last_updated_after=None, order_statuses=None, marketplace_ids=None):
    """同步订单列表（自动处理分页）"""
    client = get_sp_api_client(shop_id=shop_id)
    all_orders = []
    next_token = None
    page = 0
    seen = set()

    try:
        while True:
            page += 1
            print(f"[Orders Sync][shop_id={shop_id}] 正在获取第 {page} 页...")

            result = client.get_orders(
                created_after=created_after,
                created_before=created_before,
                last_updated_after=last_updated_after,
                order_statuses=order_statuses,
                marketplace_ids=marketplace_ids,
                max_results=100,
                next_token=next_token
            )

            payload = result.get('payload', {})
            orders = payload.get('Orders', [])
            all_orders.extend(orders)

            next_token = payload.get('NextToken')
            if not next_token:
                break

            if next_token in seen:
                raise ValueError("订单分页游标重复，未写入不完整的数据")
            seen.add(next_token)
            time.sleep(0.5)

        synced_count, error, new_orders = sync_orders_to_db(shop_id, all_orders)
        if error:
            report('orders','save','订单列表写入异常',shop_id=shop_id,market=client.marketplace_id)
        _notify_new(shop_id, new_orders)

        return {
            "synced_count": synced_count,
            "total_fetched": len(all_orders),
            "error": error,
            "next_token": None
        }

    except Exception as e:
        report('orders','sync','订单列表同步失败',shop_id=shop_id,error=e)
        return {
            "synced_count": 0,
            "total_fetched": len(all_orders),
            "error": str(e),
            "next_token": next_token
        }


def _sync_order_items(shop_id, order_id):
    """同步指定订单的商品列表（自动处理分页）"""
    client = get_sp_api_client(shop_id=shop_id)
    all_items = []
    next_token = None
    page = 0
    seen = set()
    max_pages = 50

    try:
        while True:
            page += 1
            if page > max_pages:
                raise ValueError(f"订单明细超过 {max_pages} 页，未写入部分数据")

            print(f"[Order Items Sync][shop_id={shop_id}] Order {order_id} 正在获取第 {page} 页...")

            result = client.get_order_items(order_id, next_token=next_token)
            payload = result.get('payload', {})
            items = payload.get('OrderItems', [])
            all_items.extend(items)

            next_token = payload.get('NextToken')
            if not next_token:
                break

            if next_token in seen:
                raise ValueError("订单分页游标重复，未写入不完整的数据")
            seen.add(next_token)
            time.sleep(0.5)

        synced_count, error = sync_order_items_to_db(shop_id, order_id, client.marketplace_id, all_items)
        if error:
            report('orders','items','订单商品同步失败',shop_id=shop_id,market=client.marketplace_id,
                   ref=order_id,order_id=order_id)

        return {
            "synced_count": synced_count,
            "total_fetched": len(all_items),
            "error": error
        }

    except Exception as e:
        report('orders','items','订单商品同步失败',shop_id=shop_id,market=client.marketplace_id,
               ref=order_id,order_id=order_id,error=e)
        return {
            "synced_count": 0,
            "total_fetched": len(all_items),
            "error": str(e)
        }


def _notify_new(shop_id, new_orders):
    """仅在订单事务成功后查询新订单明细并发通知。"""
    for order_data in new_orders:
        try:
            _sync_order_items(shop_id, order_data['order_id'])
        except Exception as e:
            print(f"[Order Sync] 同步新订单 {order_data['order_id']} 商品失败: {e}")
        fire('order_new',
             shop_id=shop_id,
             order_id=order_data['order_id'],
             order_status=order_data['order_status'],
             buyer_name=order_data['buyer_name'],
             purchase_date=order_data['purchase_date'],
             item_count=order_data['item_count'])
