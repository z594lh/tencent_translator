"""类目、目录和属性定义。"""
from services.shops.clients import get_sp_api_client
from services.listings.attributes import _simplify_field_schema, _build_sync_patches
from services.shops.scope import _require_shop_id, _require_shop_id_from_body


def search_catalog(query_args):
    """
    搜索亚马逊目录，检查商品是否已存在（上架流程 Step 1）
    查询参数（必填）:
        shop_id  - 店铺ID
    查询参数（至少一个）:
        keywords  - 关键词搜索
        upc       - UPC 条码
        ean       - EAN 条码
    """
    try:
        shop_id = _require_shop_id(query_args)
        keywords = query_args.get('keywords', '').strip() or None
        upc = query_args.get('upc', '').strip() or None
        ean = query_args.get('ean', '').strip() or None

        if not keywords and not upc and not ean:
            return ({"status": "error", "message": "请提供 keywords / upc / ean 至少一个参数"}), 400

        client = get_sp_api_client(shop_id=shop_id)

        # 构建搜索关键词
        search_keywords = []
        if keywords:
            search_keywords.append(keywords)
        if upc:
            search_keywords.append(upc)
        if ean:
            search_keywords.append(ean)

        result = client.search_catalog_items(
            keywords=search_keywords,
            included_data=["summaries"]
        )

        items = result.get('items', [])
        simplified = []
        for item in items:
            s = (item.get('summaries', [{}]) or [{}])[0]
            simplified.append({
                "asin": item.get('asin', ''),
                "title": s.get('itemName', ''),
                "brand": s.get('brand', ''),
                "product_type": s.get('productType', ''),
                "main_image_url": (s.get('mainImage') or {}).get('link', ''),
            })

        return ({
            "status": "success",
            "data": {
                "items": simplified,
                "total_results": len(simplified)
            }
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Catalog Search] 异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def search_product_types(query_args):
    """
    搜索 Product Type 分类（上架流程 Step 2）
    查询参数（必填）:
        shop_id   - 店铺ID
        keywords  - 搜索关键词，如 "pool vacuum"
    查询参数（可选）:
        item_name - 按商品名称搜索
    """
    try:
        shop_id = _require_shop_id(query_args)
        keywords = query_args.get('keywords', '').strip()
        item_name = query_args.get('item_name', '').strip() or None

        if not keywords:
            return ({"status": "error", "message": "缺少必填参数: keywords"}), 400

        client = get_sp_api_client(shop_id=shop_id)
        result = client.search_product_types(keywords=keywords, item_name=item_name)

        product_types = result.get('productTypes', [])
        simplified = []
        for pt in product_types:
            simplified.append({
                "name": pt.get('name', ''),
                "display_name": pt.get('displayName', ''),
                "marketplace_ids": pt.get('marketplaceIds', []),
            })

        return ({
            "status": "success",
            "data": {
                "product_types": simplified,
                "total_results": len(simplified)
            }
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Product Type Search] 异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def get_product_type_schema(query_args, product_type):
    """
    获取分类 Schema（精简版，供前端动态表单渲染）（上架流程 Step 3）
    路径参数:
        product_type - 如 POOL_VACUUM
    查询参数（必填）:
        shop_id - 店铺ID
    """
    try:
        shop_id = _require_shop_id(query_args)
        client = get_sp_api_client(shop_id=shop_id)

        # 1. 获取 product type 定义（含 S3 schema 链接 + propertyGroups）
        definition = client.get_product_type_definition(product_type)

        # 2. 从 S3 下载完整 JSON Schema
        import requests as req
        schema_link = definition.get('schema', {}).get('link', {}).get('resource', '')
        full_schema = {}
        if schema_link:
            try:
                resp = req.get(schema_link, timeout=30)
                resp.raise_for_status()
                full_schema = resp.json()
            except Exception as e:
                print(f"[Schema Download] S3 下载失败: {e}")

        # 3. 解析：收集所有字段定义和必填字段
        prop_schemas = {}
        req_attrs = set()
        defs = full_schema.get('$defs', {})

        # 从顶层 properties 收集
        top_props = full_schema.get('properties', {})
        prop_schemas.update(top_props)
        req_attrs.update(full_schema.get('required', []))

        # 从 allOf 收集（包括 $ref 引用和内联 properties/required）
        all_of = full_schema.get('allOf', [])
        for node in all_of:
            # 1) $ref 引用 → 跟踪定义
            ref = node.get('$ref', '')
            if ref.startswith('#/$defs/'):
                def_name = ref.split('#/$defs/')[1]
                d = defs.get(def_name, {})
                prop_schemas.update(d.get('properties', {}))
                req_attrs.update(d.get('required', []))
            # 2) 内联 properties / required
            if 'properties' in node:
                prop_schemas.update(node['properties'])
            if 'required' in node:
                req_attrs.update(node['required'])
            # 3) if/then 条件规则中的 required
            for key in ('if', 'then', 'else'):
                cond = node.get(key, {})
                if isinstance(cond, dict):
                    cond_all_of = cond.get('allOf', [])
                    for cn in cond_all_of:
                        for sk in ('required',):
                            if sk in cn:
                                req_attrs.update(cn[sk])
                        cn_props = cn.get('properties', {})
                        prop_schemas.update(cn_props)
                        # 嵌套 definitions ref
                        cn_ref = cn.get('$ref', '')
                        if cn_ref.startswith('#/$defs/'):
                            cn_def = defs.get(cn_ref.split('#/$defs/')[1], {})
                            prop_schemas.update(cn_def.get('properties', {}))
                            req_attrs.update(cn_def.get('required', []))
                    # then 块可能有 required
                    cond_req = cond.get('required', [])
                    req_attrs.update(cond_req)

        # 4. 构建精简字段列表
        fields = {}
        for name, defn in prop_schemas.items():
            info = _simplify_field_schema(name, defn, defs)
            if info:
                info['required'] = name in req_attrs
                fields[name] = info

        # 5. propertyGroups
        groups_raw = definition.get('propertyGroups', {})
        groups = {}
        for gk, gv in groups_raw.items():
            groups[gk] = {
                "title": gv.get('title', gk),
                "description": gv.get('description', ''),
                "fields": gv.get('propertyNames', [])
            }

        return ({
            "status": "success",
            "data": {
                "product_type": product_type,
                "display_name": definition.get('displayName', ''),
                "requirements_enforced": definition.get('requirementsEnforced', ''),
                "required": sorted(req_attrs),
                "fields": fields,
                "groups": groups
            }
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Product Type Schema] 异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500
