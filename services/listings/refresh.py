"""刊登刷新、变体和商品同步。"""
import json
from services.shops.clients import get_sp_api_client
from core.database import get_db_connection
from services.listings import pricing
from services.listings.attributes import _simplify_field_schema, _build_sync_patches
from services.listings.sync import _sync_product_from_listing, _sync_listings
from services.listings.repository import sync_listings_to_db, _get_listings_from_db, _get_listing_detail_from_db
from services.shops.scope import _require_shop_id, _require_shop_id_from_body


def sync_listings(read_json):
    """
    手动触发 Listing 同步（从 SP-API 写入数据库）
    请求体（必填）:
        shop_id  - 店铺ID
    请求体（可选）:
        included_data  - 额外包含数据，默认 ["summaries", "attributes", "issues"]
        page_size      - 每页拉取数量，默认 20
    """
    try:
        data = read_json() or {}
        shop_id = _require_shop_id_from_body(data)
        included_data = data.get('included_data', ["summaries", "attributes", "issues"])
        page_size = data.get('page_size', 20)

        result = _sync_listings(
            shop_id=shop_id,
            included_data=included_data,
            page_size=page_size
        )

        if result.get("error"):
            return {"status": "error", "message": result["error"], "data": result}, 502
        msg = f"同步完成，共处理 {result.get('synced_count', 0)} 条 Listing"
        deleted = result.get('deleted_listings', 0)
        if deleted:
            msg += f"，标记 {deleted} 条已删除"
        return ({
            "status": "success",
            "message": msg,
            "data": result
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing Sync] 同步异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def sync_single_listing(read_json, sku):
    """
    从 SP-API 实时拉取单条 Listing 并写入本地数据库
    适用于修改（标题/价格/描述/五点）后刷新验证
    请求体（必填）:
        shop_id  - 店铺ID
    """
    try:
        data = read_json() or {}
        shop_id = _require_shop_id_from_body(data)
        included_data = data.get('included_data', ["summaries", "attributes", "issues"])

        client = get_sp_api_client(shop_id=shop_id)
        seller_id = client.seller_id or ''
        marketplace_id = client.marketplace_id

        result = client.get_listings_item(sku=sku, included_data=included_data)

        if not result or not isinstance(result, dict) or not result.get('sku'):
            return ({
                "status": "error",
                "message": f"SP-API 未返回 Listing {sku} 数据，可能该 SKU 尚未同步到亚马逊或参数错误"
            }), 404

        synced_count, error, _ = sync_listings_to_db(
            shop_id, marketplace_id, seller_id, [result]
        )

        if error:
            return ({
                "status": "error",
                "message": f"同步到数据库失败: {error}"
            }), 500

        detail = _get_listing_detail_from_db(shop_id=shop_id, sku=sku)

        return ({
            "status": "success",
            "message": f"Listing {sku} 同步成功",
            "data": detail
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing Sync Single] 同步单条异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def sync_listing_to_product(read_json, sku):
    """
    将已保存的Listing固定字段同步到products，已有名称/申报资料保留且不再调用AI。
    父体同步全部子体；仅新产品首次生成或复用同组申报信息，不覆盖已有子体的资料。
    请求体（必填）:
        shop_id  - 店铺ID
    """
    try:
        data = read_json() or {}
        shop_id = _require_shop_id_from_body(data)

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT parentage_level, parent_sku FROM amazon_listings WHERE shop_id = %s AND sku = %s",
                    (shop_id, sku)
                )
                row = cursor.fetchone()
        finally:
            conn.close()

        if not row:
            return ({"status": "error", "message": f"Listing {sku} 不存在"}), 404

        level = (row.get('parentage_level') or '').strip().lower()

        if level == 'parent' or level == 'variation_parent':
            conn = get_db_connection()
            try:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "SELECT sku FROM amazon_listings WHERE shop_id = %s AND parent_sku = %s",
                        (shop_id, sku)
                    )
                    children = [r['sku'] for r in cursor.fetchall()]
            finally:
                conn.close()

            if not children:
                return ({"status": "error", "message": f"父体 {sku} 下没有子体"}), 400

            first_result = _sync_product_from_listing(shop_id, children[0])
            if first_result.get('status') == 'error':
                return (first_result), 500
            decl_info = first_result.get('decl_info')

            results = [first_result]
            for child_sku in children[1:]:
                try:
                    r = _sync_product_from_listing(shop_id, child_sku, decl_info=decl_info)
                    results.append(r)
                    if not decl_info and r.get('status') == 'success':
                        decl_info = r.get('decl_info')
                except Exception as e:
                    results.append({"status": "error", "sku": child_sku, "message": str(e)})

            return ({
                "status": "success",
                "message": f"父体 {sku} 下 {len(children)} 个子体已同步",
                "data": {
                    "parent_sku": sku,
                    "child_count": len(children),
                    "results": results
                }
            })
        else:
            result = _sync_product_from_listing(shop_id, sku)
            if result.get('status') == 'error':
                code = 404 if '不存在' in result.get('message', '') else 500
                return (result), code
            return (result)

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Sync to Product] 同步异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def sync_fields_to_variants(read_json, sku):
    """
    将源 SKU 的指定字段同步到同父体下的其他变体
    请求体（必填）:
        shop_id     - 店铺ID
        target_skus - 目标变体 SKU 列表
        fields      - 要同步的字段编码列表
    """
    try:
        data = read_json() or {}
        shop_id = _require_shop_id_from_body(data)
        target_skus = data.get('target_skus', [])
        fields = data.get('fields', [])

        if not target_skus or not isinstance(target_skus, list):
            return ({"status": "error", "message": "缺少必填字段: target_skus（必须为数组）"}), 400
        if not fields or not isinstance(fields, list):
            return ({"status": "error", "message": "缺少必填字段: fields（必须为数组）"}), 400

        valid_fields = {
            'item_name', 'title_differentiation', 'product_description',
            'bullet_point_1', 'bullet_point_2', 'bullet_point_3',
            'bullet_point_4', 'bullet_point_5', 'generic_keyword'
        }
        invalid = [f for f in fields if f not in valid_fields]
        if invalid:
            return ({"status": "error", "message": f"无效的字段: {invalid}"}), 400

        source = _get_listing_detail_from_db(shop_id, sku)
        if not source:
            return ({"status": "error", "message": f"源 Listing {sku} 不存在"}), 404

        source_parent = (source.get('parent_sku') or '').strip()
        if not source_parent:
            return ({"status": "error", "message": "当前 SKU 没有 parent_sku，无法同步"}), 400

        source_attrs = {}
        raw = source.get('attributes_json', '{}')
        if raw and raw != '{}':
            try:
                source_attrs = json.loads(raw) if isinstance(raw, str) else raw
            except (json.JSONDecodeError, TypeError):
                pass

        client = get_sp_api_client(shop_id=shop_id)
        seller_id = client.seller_id or ''
        marketplace_id = client.marketplace_id

        updated_count = 0
        failed_count = 0
        failures = []

        for target_sku in target_skus:
            try:
                tgt_name = str(target_sku).strip()
                if not tgt_name:
                    failed_count += 1
                    failures.append({"sku": "", "error": "目标 SKU 为空"})
                    continue

                target = _get_listing_detail_from_db(shop_id, tgt_name)
                if not target:
                    failed_count += 1
                    failures.append({"sku": tgt_name, "error": "目标 Listing 不存在"})
                    continue

                target_parent = (target.get('parent_sku') or '').strip()
                if target_parent != source_parent:
                    failed_count += 1
                    failures.append({"sku": tgt_name, "error": "目标 SKU 与源 SKU 不在同一父体下"})
                    continue

                target_attrs = {}
                raw_t = target.get('attributes_json', '{}')
                if raw_t and raw_t != '{}':
                    try:
                        target_attrs = json.loads(raw_t) if isinstance(raw_t, str) else raw_t
                    except (json.JSONDecodeError, TypeError):
                        pass

                patches = _build_sync_patches(source_attrs, target_attrs, fields)
                if not patches:
                    failed_count += 1
                    failures.append({"sku": tgt_name, "error": "没有有效的字段值可以同步"})
                    continue

                product_type = target.get('product_type', '')

                result = client.patch_listings_item(sku=tgt_name, patches=patches, product_type=product_type)
                pricing.accepted_submission(result)

                fetched = client.get_listings_item(sku=tgt_name, included_data=["summaries", "attributes", "issues"])
                if fetched and isinstance(fetched, dict) and fetched.get('sku'):
                    sync_listings_to_db(shop_id, marketplace_id, seller_id, [fetched])

                updated_count += 1
            except Exception as e:
                print(f"[Sync to Variants] 同步变体 {target_sku} 异常: {str(e)}")
                failed_count += 1
                failures.append({"sku": str(target_sku), "error": str(e)})

        return ({
            "status": "success",
            "message": f"Amazon已接受 {updated_count} 个变体的修改提交，最终属性需回读核实" if failed_count == 0 else "部分变体未完成，请核对失败详情；已接受不等于最终生效",
            "data": {
                "source_sku": sku,
                "target_skus": target_skus,
                "fields": fields,
                "updated_count": updated_count,
                "failed_count": failed_count,
                "failures": failures
            }
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing] 同步字段到变体异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500
