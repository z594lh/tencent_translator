"""同步 Listing 与关联商品。"""
import time
import threading
from services.incident_center import check, report
from services.incident_center.business import sync_result
from services.shops.clients import get_sp_api_client
from core.database import get_db_connection
from core.validation import DomainError
from services.permissions.shop_scope import current, resolve
from services.products import bindings
from services.products.suggestions import MISSING_SQL
from services.listings import product_sync as listing_product_sync
from services.listings.repository import sync_listings_to_db, _get_listing_detail_from_db


def _sync_product_from_listing(shop_id, sku, *, actor_id=None):
    listing = _get_listing_detail_from_db(shop_id, sku, product_only=True)
    return listing_product_sync.sync_from_listing(sku, listing, actor_id=actor_id)


def _auto_sync_products(shop_id, skus, *, market='', scope='', actor_id=None):
    """每批只取未建档或有空项的非父体。同档案优先初始关联，每批至多请求一次。"""
    if skus==[]:
        return 0
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            access = resolve(cursor,actor_id) if actor_id else bindings.actor(cursor)
            access.require(shop_id)
            clause = ' AND BINARY l.sku IN %s' if skus else ''
            cursor.execute(f"""SELECT l.sku,b.product_id FROM amazon_listings l
                JOIN amazon_shops s ON s.id=l.shop_id AND s.status=1
                AND BINARY l.marketplace_id=BINARY s.marketplace_id AND BINARY l.seller_id=BINARY s.seller_id
                LEFT JOIN product_listing_bindings b ON b.shop_id=l.shop_id AND b.seller_sku=l.sku COLLATE utf8mb4_bin
                LEFT JOIN products p ON p.id=b.product_id
                LEFT JOIN product_manual_links m ON m.shop_id=l.shop_id AND m.seller_sku=l.sku COLLATE utf8mb4_bin
                WHERE l.shop_id=%s AND (%s='' OR l.marketplace_id=%s) AND l.is_deleted=0
                AND LOWER(TRIM(IFNULL(l.parentage_level,''))) NOT IN ('parent','variation_parent')
                AND ((b.id IS NULL AND m.shop_id IS NULL) OR
                  (p.status=1 AND BINARY b.seller_id=BINARY s.seller_id AND BINARY b.marketplace_id=BINARY s.marketplace_id
                   AND (NULLIF(b.asin,'') IS NULL OR BINARY l.asin=BINARY b.asin)
                   AND (p.ai_fill_until IS NULL OR p.ai_fill_until<=UTC_TIMESTAMP(6))
                   AND ({MISSING_SQL}) AND {bindings.complete_scope(access)}))
                {clause} ORDER BY b.is_primary DESC,l.id""",
                (shop_id,market,market,tuple(skus)) if skus else (shop_id,market,market))
            rows = cursor.fetchall()
    finally:
        conn.close()
    failed = []
    seen = set()
    for row in rows:
        sku = row['sku']
        if row['product_id']:
            if row['product_id'] in seen:
                continue
            seen.add(row['product_id'])
        try:
            result = _sync_product_from_listing(shop_id,sku,actor_id=actor_id)
            if result.get('status')!='success':
                failed.append(sku)
        except DomainError as exc:
            if exc.status == 403:
                raise
            if exc.status != 409:
                failed.append(sku)
        except Exception:
            failed.append(sku)
    if failed:
        check('listing',None,[dict(code='product_sync',title='关联商品同步失败',ref=sku,sku=sku)
              for sku in failed],shop_id=shop_id,market=market,scope=scope)
    return len(failed)


def _sync_linked_products(shop_id, skus, market, scope, actor_id):
    try:
        return _auto_sync_products(shop_id, skus, market=market, scope=scope, actor_id=actor_id) or 0
    except DomainError:
        raise
    except Exception as exc:
        report('listing','product_interrupted','关联商品同步中断',shop_id=shop_id,market=market,
               scope=scope,ref=skus or shop_id,qty=len(skus or []),error=exc)
        raise


def required_data(included):
    if included is not None and (not isinstance(included, list) or not all(isinstance(k, str) for k in included)):
        raise ValueError('请求字段格式错误')
    return list(dict.fromkeys(['summaries', 'attributes', 'issues', *(included or [])]))


def _sync_listings(shop_id, included_data=None, page_size=20, sync_products_async=True, progress=None, expected_scope=None, actor_id=None):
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
        candidates = (full.get('product_candidates',new_skus) if full is not None
                      else [item['sku'] for item in all_items])
        actor_id = actor_id or current().actor or None
        if not error and candidates:
            if sync_products_async:
                print(f"[Listing Sync][shop_id={shop_id}] 核对 {len(candidates)} 个销售 SKU，后台异步同步到产品表...")
                threading.Thread(
                    target=_sync_linked_products,
                    args=(shop_id, candidates, marketplace_id, (seller_id, binding), actor_id),
                    daemon=True
                ).start()
            else:
                print(f"[Listing Sync][shop_id={shop_id}] 核对 {len(candidates)} 个销售 SKU，同步到产品表...")
                try:
                    product_failures = _sync_linked_products(shop_id, candidates, marketplace_id, (seller_id, binding), actor_id)
                except Exception:
                    product_failures = len(candidates)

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
