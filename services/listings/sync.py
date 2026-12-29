"""同步 Listing 与关联商品。"""
import time
import threading
from services.shops.clients import get_sp_api_client
from core.database import get_db_connection
from services.listings import product_sync as listing_product_sync
from services.listings.repository import sync_listings_to_db, _get_listing_detail_from_db


def _sync_product_from_listing(shop_id, sku, decl_info=None):
    """核对指定店铺的本地Listing，再委托共用服务同步产品，保留原调用入口。"""
    return listing_product_sync.sync_from_listing(sku, _get_listing_detail_from_db(shop_id, sku), decl_info)


def _auto_sync_products(shop_id, skus):
    """新增Listing按父体分组同步产品，保留已有资料，新子体复用首次有效申报信息。"""
    if not skus:
        return

    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            placeholders = ','.join(['%s'] * len(skus))
            cursor.execute(
                f"SELECT sku, parentage_level, parent_sku FROM amazon_listings WHERE shop_id = %s AND sku IN ({placeholders})",
                [shop_id] + list(skus)
            )
            rows = cursor.fetchall()
    finally:
        conn.close()

    child_by_parent = {}
    for row in rows:
        level = (row.get('parentage_level') or '').strip().lower()
        parent_sku = (row.get('parent_sku') or '').strip()
        sku = row['sku']

        if level == 'parent' or level == 'variation_parent':
            print(f"[AutoSync] 跳过父体 [{sku}]")
            continue

        if not parent_sku:
            child_by_parent.setdefault('__no_parent__', []).append(sku)
        else:
            child_by_parent.setdefault(parent_sku, []).append(sku)

    print(f"[AutoSync][shop_id={shop_id}] 开始异步同步产品，共 {len(child_by_parent)} 个分组...")

    for parent_sku, child_skus in child_by_parent.items():
        if not child_skus:
            continue
        first_sku = child_skus[0]

        try:
            result = _sync_product_from_listing(shop_id, first_sku)
            action = result.get('data', {}).get('action', '?') if result.get('status') == 'success' else 'error'
            print(f"[AutoSync][shop_id={shop_id}] 产品同步 [{first_sku}]: {action}")
            decl_info = result.get('decl_info') if result.get('status') == 'success' else None
        except Exception as e:
            print(f"[AutoSync][shop_id={shop_id}] 产品同步异常 [{first_sku}]: {e}")
            decl_info = None

        for sku in child_skus[1:]:
            try:
                result = _sync_product_from_listing(shop_id, sku, decl_info=decl_info)
                if not decl_info and result.get('status') == 'success':
                    decl_info = result.get('decl_info')
                action = result.get('data', {}).get('action', '?') if result.get('status') == 'success' else 'error'
                print(f"[AutoSync][shop_id={shop_id}] 产品同步 [{sku}]: {action}")
            except Exception as e:
                print(f"[AutoSync][shop_id={shop_id}] 产品同步异常 [{sku}]: {e}")

    print(f"[AutoSync][shop_id={shop_id}] 异步产品同步完成")


def _sync_listings(shop_id, included_data=None, page_size=20, sync_products_async=True):
    """
    同步 Listing 数据到数据库（自动处理分页）
    sync_products_async=True: 后台线程异步同步产品表（适合前端接口，秒返）
    sync_products_async=False: 同步等待产品表写入完成（适合 cron，避免进程退出杀线程）
    """
    client = get_sp_api_client(shop_id=shop_id)
    seller_id = client.seller_id or ''
    marketplace_id = client.marketplace_id

    all_items = []
    next_token = None
    page = 0
    seen = set()
    expected = None
    total_fetched = 0

    try:
        while True:
            page += 1
            print(f"[Listing Sync][shop_id={shop_id}] 正在获取第 {page} 页...")

            result = client.get_listings_items(
                included_data=included_data,
                page_size=page_size,
                next_token=next_token
            )

            if not isinstance(result, dict):
                raise ValueError("Listing 响应格式异常，未更新库存关联")
            payload = result if 'items' in result else result.get('payload', {})
            items = payload.get('items')
            if not isinstance(items, list) or any(not isinstance(i, dict) or not i.get('sku') for i in items):
                raise ValueError("Listing 分页数据不完整，已保留原数据")
            if page == 1:
                expected = payload.get('numberOfResults')
            all_items.extend(items)
            total_fetched += len(items)
            next_token = (payload.get('nextToken') or payload.get('pagination', {}).get('nextToken')
                          or result.get('nextToken') or result.get('pagination', {}).get('nextToken'))
            if not next_token:
                if expected is not None and len({i['sku'] for i in all_items}) < int(expected):
                    raise ValueError("Listing 数量少于平台返回总数，已保留原数据")
                break
            if next_token in seen:
                raise ValueError("Listing 分页游标重复，已保留原数据")
            seen.add(next_token)

            time.sleep(0.5)

        synced_count, error, new_skus = sync_listings_to_db(shop_id, marketplace_id, seller_id, all_items)

        deleted_count = 0
        if not error:
            amazon_skus = set()
            for item in all_items:
                sku = item.get('sku', '')
                if sku:
                    amazon_skus.add(sku)

            if amazon_skus:
                conn = get_db_connection()
                try:
                    with conn.cursor() as cursor:
                        placeholders = ','.join(['%s'] * len(amazon_skus))
                        cursor.execute(
                            f"UPDATE amazon_listings SET is_deleted = 1 WHERE shop_id = %s AND marketplace_id = %s AND sku NOT IN ({placeholders})",
                            [shop_id, marketplace_id] + list(amazon_skus)
                        )
                        deleted_count = cursor.rowcount
                    conn.commit()
                except Exception as e:
                    conn.rollback()
                    deleted_count = 0
                    error = f"已同步商品，但标记已删除 Listing 失败: {e}"
                finally:
                    conn.close()

            if deleted_count:
                print(f"[Listing Sync][shop_id={shop_id}] 标记 {deleted_count} 条 Amazon 已删除的 Listing")

        if new_skus and not error:
            if sync_products_async:
                print(f"[Listing Sync][shop_id={shop_id}] 检测到 {len(new_skus)} 个新增 Listing，后台异步同步到产品表...")
                threading.Thread(
                    target=_auto_sync_products,
                    args=(shop_id, new_skus),
                    daemon=True
                ).start()
            else:
                print(f"[Listing Sync][shop_id={shop_id}] 检测到 {len(new_skus)} 个新增 Listing，同步到产品表...")
                _auto_sync_products(shop_id, new_skus)

        return {
            "synced_count": synced_count,
            "total_fetched": total_fetched,
            "new_listings": len(new_skus),
            "deleted_listings": deleted_count,
            "error": error,
            "next_token": None
        }

    except Exception as e:
        return {
            "synced_count": 0,
            "total_fetched": total_fetched,
            "new_listings": 0,
            "error": str(e),
            "next_token": next_token
        }
