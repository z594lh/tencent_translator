"""刊登读取、创建、更新与删除。"""
from services.shops.clients import get_sp_api_client
from services.listings import pricing
from services.listings.repository import sync_listings_to_db, _get_listings_from_db, _get_listing_detail_from_db
from services.shops.scope import _require_shop_id, _require_shop_id_from_body


def get_listing_detail_spapi(query_args, sku):
    """
    实时从 SP-API 抓取单个 Listing 详情（不走数据库缓存）
    查询参数（必填）:
        shop_id  - 店铺ID
    查询参数（可选）:
        included_data  - 额外包含数据
    """
    try:
        shop_id = _require_shop_id(query_args)
        included_data = query_args.get('included_data', '').strip() or None
        included_data_list = None
        if included_data:
            included_data_list = [x.strip() for x in included_data.split(',') if x.strip()]

        client = get_sp_api_client(shop_id=shop_id)
        result = client.get_listings_item(sku=sku, included_data=included_data_list)

        return ({
            "status": "success",
            "data": result
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing SP-API] 实时抓取异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def create_listing(read_json):
    """
    上架 Listing（创建新商品）
    请求体（必填）:
        shop_id, sku, product_type, attributes
    """
    try:
        data = read_json() or {}
        shop_id = _require_shop_id_from_body(data)
        sku = data.get('sku', '').strip()
        product_type = data.get('product_type', '').strip()
        attributes = data.get('attributes')
        requirements = data.get('requirements', 'LISTING')
        condition_type = data.get('condition_type')

        if not sku:
            return ({"status": "error", "message": "缺少必填字段: sku"}), 400
        if not product_type:
            return ({"status": "error", "message": "缺少必填字段: product_type"}), 400
        if not attributes or not isinstance(attributes, dict):
            return ({"status": "error", "message": "缺少必填字段: attributes（必须为对象）"}), 400

        client = get_sp_api_client(shop_id=shop_id)
        seller_id = client.seller_id or ''
        marketplace_id = client.marketplace_id
        result = client.put_listings_item(
            sku=sku,
            product_type=product_type,
            attributes=attributes,
            requirements=requirements,
            condition_type=condition_type
        )

        fetched = client.get_listings_item(sku=sku, included_data=["summaries", "attributes", "issues"])
        if fetched and isinstance(fetched, dict) and fetched.get('sku'):
            synced_count, sync_error, _ = sync_listings_to_db(
                shop_id, marketplace_id, seller_id, [fetched]
            )
            if sync_error:
                print(f"[Amazon Listing] 上架后同步本地DB失败: {sync_error}")

        detail = _get_listing_detail_from_db(shop_id=shop_id, sku=sku)

        return ({
            "status": "success",
            "message": "Listing 上架成功",
            "data": detail
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing] 上架异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def update_listing(read_json, sku):
    """
    修改 Listing（完全覆盖式更新）
    请求体（必填）:
        shop_id, product_type, attributes
    """
    try:
        data = read_json() or {}
        shop_id = _require_shop_id_from_body(data)
        product_type = data.get('product_type', '').strip()
        attributes = data.get('attributes')
        requirements = data.get('requirements', 'LISTING')
        condition_type = data.get('condition_type')

        if not product_type:
            return ({"status": "error", "message": "缺少必填字段: product_type"}), 400
        if not attributes or not isinstance(attributes, dict):
            return ({"status": "error", "message": "缺少必填字段: attributes（必须为对象）"}), 400

        client = get_sp_api_client(shop_id=shop_id)
        seller_id = client.seller_id or ''
        marketplace_id = client.marketplace_id
        result = client.put_listings_item(
            sku=sku,
            product_type=product_type,
            attributes=attributes,
            requirements=requirements,
            condition_type=condition_type
        )

        fetched = client.get_listings_item(sku=sku, included_data=["summaries", "attributes", "issues"])
        if fetched and isinstance(fetched, dict) and fetched.get('sku'):
            synced_count, sync_error, _ = sync_listings_to_db(
                shop_id, marketplace_id, seller_id, [fetched]
            )
            if sync_error:
                print(f"[Amazon Listing] 更新后同步本地DB失败: {sync_error}")

        detail = _get_listing_detail_from_db(shop_id=shop_id, sku=sku)

        return ({
            "status": "success",
            "message": "Listing 更新成功",
            "data": detail
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing] 更新异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def patch_listing(read_json, sku):
    """
    部分更新 Listing（JSON Patch）
    请求体（必填）:
        shop_id, patches
    """
    try:
        data = read_json() or {}
        shop_id = _require_shop_id_from_body(data)
        patches = data.get('patches')
        product_type = data.get('product_type')

        if not patches or not isinstance(patches, list):
            return ({"status": "error", "message": "缺少必填字段: patches（必须为数组）"}), 400

        if any(not isinstance(patch, dict) or not isinstance(patch.get('path'), str) for patch in patches):
            return ({"status": "error", "message": "patches结构无效"}), 400
        if any(patch['path'] == '/attributes' or patch['path'].startswith('/attributes/purchasable_offer') for patch in patches):
            return ({"status": "error", "message": "价格请使用独立价格编辑面板，避免覆盖或误清除现有报价"}), 400

        client = get_sp_api_client(shop_id=shop_id)
        seller_id = client.seller_id or ''
        marketplace_id = client.marketplace_id
        result = client.patch_listings_item(
            sku=sku,
            patches=patches,
            product_type=product_type
        )
        submission = pricing.accepted_submission(result)

        fetched = client.get_listings_item(sku=sku, included_data=["summaries", "attributes", "issues"])
        if fetched and isinstance(fetched, dict) and fetched.get('sku'):
            synced_count, sync_error, _ = sync_listings_to_db(
                shop_id, marketplace_id, seller_id, [fetched]
            )
            if sync_error:
                print(f"[Amazon Listing] 部分更新后同步本地DB失败: {sync_error}")

        detail = _get_listing_detail_from_db(shop_id=shop_id, sku=sku)

        return ({
            "status": "success",
            "message": "Amazon已接受Listing修改提交；最终生效以平台处理及回读为准",
            "data": detail,
            "submission": submission
        })

    except pricing.PricingError as e:
        return ({"status": "error", "message": str(e), "data": e.details}), e.code
    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing] 部分更新异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def delete_listing(query_args, sku):
    """
    删除 Listing
    查询参数（必填）:
        shop_id  - 店铺ID
    查询参数（可选）:
        marketplace_ids - 可选，逗号分隔
    """
    try:
        shop_id = _require_shop_id(query_args)
        marketplace_ids = query_args.get('marketplace_ids', '').strip() or None
        marketplace_ids_list = None
        if marketplace_ids:
            marketplace_ids_list = [x.strip() for x in marketplace_ids.split(',') if x.strip()]

        client = get_sp_api_client(shop_id=shop_id)
        result = client.delete_listings_item(sku=sku, marketplace_ids=marketplace_ids_list)

        return ({
            "status": "success",
            "message": "Listing 删除成功",
            "data": result
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing] 删除异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500
