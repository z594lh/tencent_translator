"""同步 Listing 与关联商品。"""
import time
import threading
from services.incident_center import check, report
from services.incident_center.business import sync_result
from services.shops.clients import get_sp_api_client
from core.database import get_db_connection
from services.listings import product_sync as listing_product_sync
from services.listings.repository import sync_listings_to_db, _get_listing_detail_from_db


def _sync_product_from_listing(shop_id, sku, decl_info=None):
    """核对指定店铺的本地Listing，再委托共用服务同步产品，保留原调用入口。"""
    return listing_product_sync.sync_from_listing(sku, _get_listing_detail_from_db(shop_id, sku), decl_info)


def _auto_sync_products(shop_id, skus, *, market='', scope=''):
    """新增Listing按父体分组同步产品，保留已有资料，新子体复用首次有效申报信息。"""
    if not skus:
        return

    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            placeholders = ','.join(['%s'] * len(skus))
            cursor.execute(
                f"SELECT sku, parentage_level, parent_sku FROM amazon_listings WHERE shop_id = %s AND is_deleted=0 AND marketplace_id=(SELECT marketplace_id COLLATE utf8mb4_unicode_ci FROM amazon_shops WHERE id=%s) AND sku IN ({placeholders})",
                [shop_id, shop_id] + list(skus)
            )
            rows = cursor.fetchall()
    finally:
        conn.close()

    child_by_parent = {}
    failed_skus = []
    for row in rows:
        level = (row.get('parentage_level') or '').strip().lower()
        parent_sku = (row.get('parent_sku') or '').strip()
        sku = row['sku']

        if level == 'parent' or level == 'variation_parent':
            print(f"[AutoSync] 跳过父体 [{sku}]")
            continue

        if not parent_sku:
            child_by_parent[(None, sku)] = [sku]
        else:
            child_by_parent.setdefault(parent_sku, []).append(sku)

    print(f"[AutoSync][shop_id={shop_id}] 开始异步同步产品，共 {len(child_by_parent)} 个分组...")

    for parent_sku, child_skus in child_by_parent.items():
        if not child_skus:
            continue
        first_sku = child_skus[0]

        try:
            result = _sync_product_from_listing(shop_id, first_sku)
            if result.get("status") != "success":
                failed_skus.append(first_sku)
            action = result.get('data', {}).get('action', '?') if result.get('status') == 'success' else 'error'
            print(f"[AutoSync][shop_id={shop_id}] 产品同步 [{first_sku}]: {action}")
            decl_info = result.get('decl_info') if result.get('status') == 'success' else None
        except Exception as e:
            failed_skus.append(first_sku)
            print(f"[AutoSync][shop_id={shop_id}] 产品同步异常 [{first_sku}]: {type(e).__name__}")
            decl_info = None

        for sku in child_skus[1:]:
            try:
                result = _sync_product_from_listing(shop_id, sku, decl_info=decl_info)
                if not decl_info and result.get('status') == 'success':
                    decl_info = result.get('decl_info')
                if result.get("status") != "success":
                    failed_skus.append(sku)
                action = result.get('data', {}).get('action', '?') if result.get('status') == 'success' else 'error'
                print(f"[AutoSync][shop_id={shop_id}] 产品同步 [{sku}]: {action}")
            except Exception as e:
                failed_skus.append(sku)
                print(f"[AutoSync][shop_id={shop_id}] 产品同步异常 [{sku}]: {type(e).__name__}")

    print(f"[AutoSync][shop_id={shop_id}] 异步产品同步完成")
    if failed_skus:
        check('listing',None,[dict(code='product_sync',title='关联商品同步失败',ref=sku,sku=sku)
                              for sku in failed_skus],shop_id=shop_id,market=market,scope=scope)
    return len(failed_skus)


def _sync_linked_products(shop_id, skus, market, scope):
    # 新增商品只在首次刊登时处理，下次全量同步不能替代本批商品的复核。
    try:
        return _auto_sync_products(shop_id, skus, market=market, scope=scope) or 0
    except Exception as exc:
        report('listing','product_interrupted','关联商品同步中断',shop_id=shop_id,market=market,
               scope=scope,ref=skus,qty=len(skus),error=exc)
        raise


def required_data(included):
    if included is not None and (not isinstance(included, list) or not all(isinstance(k, str) for k in included)):
        raise ValueError('请求字段格式错误')
    return list(dict.fromkeys(['summaries', 'attributes', 'issues', *(included or [])]))


def _sync_listings(shop_id, included_data=None, page_size=20, sync_products_async=True, progress=None, expected_scope=None):
    """
    同步 Listing 数据到数据库（自动处理分页）
    sync_products_async=True: 后台线程异步同步产品表（适合前端接口，秒返）
    sync_products_async=False: 同步等待产品表写入完成（适合 cron，避免进程退出杀线程）
    """
    client = get_sp_api_client(shop_id=shop_id)
    seller_id = client.seller_id or ''
    marketplace_id = client.marketplace_id

    included_data = required_data(included_data)
    binding = (client.credential_group_id, client.region)
    if expected_scope and (marketplace_id, seller_id, *binding) != tuple(
            expected_scope[k] for k in ('marketplace_id', 'seller_id', 'credential_group_id', 'region')):
        raise ValueError('任务创建后店铺授权发生变化')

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
            if progress:
                progress(page, total_fetched, expected)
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

        if not all_items:
            raise ValueError("平台返回空列表，保留原数据，请核实店铺")
        if expected is not None and len(all_items) != int(expected):
            raise ValueError("分页总数不一致，保留原数据")
        # 无总数时仍刷新有效刊登，但不据此判定旧 SKU 已删除。
        full = {} if expected is not None else None
        synced_count, error, new_skus = sync_listings_to_db(
            shop_id, marketplace_id, seller_id, all_items, full=full, binding=binding)
        deleted_count = full.get('deleted', 0) if full is not None and not error else 0

        product_failures = 0
        if new_skus and not error:
            if sync_products_async:
                print(f"[Listing Sync][shop_id={shop_id}] 检测到 {len(new_skus)} 个新增 Listing，后台异步同步到产品表...")
                threading.Thread(
                    target=_sync_linked_products,
                    args=(shop_id, new_skus, marketplace_id, (seller_id, binding)),
                    daemon=True
                ).start()
            else:
                print(f"[Listing Sync][shop_id={shop_id}] 检测到 {len(new_skus)} 个新增 Listing，同步到产品表...")
                try:
                    product_failures = _sync_linked_products(shop_id, new_skus, marketplace_id, (seller_id, binding))
                except Exception:
                    product_failures = len(new_skus)

        sync_result('listing','sync','Listing 同步失败',shop_id,bool(error),
                    market=marketplace_id,scope=(seller_id,binding))
        return {
            "synced_count": synced_count,
            "product_failures": product_failures,
            "total_fetched": total_fetched,
            "new_listings": len(new_skus),
            "deleted_listings": deleted_count,
            "error": error,
            "next_token": None
        }

    except Exception as e:
        sync_result('listing','sync','Listing 同步失败',shop_id,True,error=e,
                    market=marketplace_id,scope=(seller_id,binding))
        return {
            "synced_count": 0,
            "total_fetched": total_fetched,
            "new_listings": 0,
            "error": str(e),
            "next_token": next_token
        }
