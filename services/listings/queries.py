"""刊登列表、详情与排名。"""
from services.listings.bsr import attach_bsr_info, get_bsr_trend
from services.listings.repository import sync_listings_to_db, _get_listings_from_db, _get_listing_detail_from_db
from services.shops.scope import _require_shop_id, _require_shop_id_from_body


def get_listings(query_args):
    """
    从数据库分页查询 Listing 列表
    查询参数（必填）:
        shop_id       - 店铺ID
    查询参数（可选）:
        sku           - 按 SKU 精确筛选
        asin          - 按 ASIN 筛选
        product_type  - 按商品类型筛选
        status        - 按状态筛选（如 DISCOVERABLE）
        parent_sku    - 按父 SKU 筛选
        keyword       - 按标题/品牌模糊搜索
        page          - 页码，默认 1
        page_size     - 每页数量，默认 20
    """
    try:
        shop_id = _require_shop_id(query_args)
        sku = query_args.get('sku', '').strip() or None
        asin = query_args.get('asin', '').strip() or None
        product_type = query_args.get('product_type', '').strip() or None
        status = query_args.get('status', '').strip() or None
        parent_sku = query_args.get('parent_sku', '').strip() or None
        keyword = query_args.get('keyword', '').strip() or None
        has_issues = query_args.get('has_issues', '').strip() or None
        page = int(query_args.get('page', 1))
        page_size = int(query_args.get('page_size', 20))

        if page < 1:
            page = 1
        if page_size < 1 or page_size > 500:
            page_size = 20

        result = _get_listings_from_db(
            shop_id=shop_id,
            sku=sku, asin=asin, product_type=product_type,
            status=status, parent_sku=parent_sku, keyword=keyword,
            has_issues=has_issues,
            page=page, page_size=page_size
        )

        return ({
            "status": "success",
            "data": result
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing DB] 查询异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def get_listing_detail(query_args, sku):
    """
    从数据库查询单个 Listing 详情（含子表数据：图片、五点、issues、报价）
    查询参数（必填）:
        shop_id  - 店铺ID
    """
    try:
        shop_id = _require_shop_id(query_args)
        result = _get_listing_detail_from_db(shop_id=shop_id, sku=sku)
        if not result:
            return ({"status": "error", "message": "Listing 不存在"}), 404

        return ({
            "status": "success",
            "data": result
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing DB] 详情查询异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def get_listing_bsr_trend(query_args, sku):
    """
    查询单个 Listing 的 BSR 排名历史趋势（供弹框展示折线图）
    查询参数（必填）:
        shop_id  - 店铺ID
    查询参数（可选）:
        days - 最近 N 天，默认全部历史
    """
    try:
        shop_id = _require_shop_id(query_args)
        days = query_args.get('days', '').strip()
        if days:
            try:
                days = int(days)
            except ValueError:
                days = None

        listing = _get_listing_detail_from_db(shop_id=shop_id, sku=sku)
        if not listing:
            return ({"status": "error", "message": "Listing 不存在"}), 404

        asin = (listing.get('asin') or '').strip()
        if not asin:
            return ({"status": "error", "message": "该 Listing 没有 ASIN"}), 400

        marketplace_id = listing.get('marketplace_id') or 'ATVPDKIKX0DER'
        trend = get_bsr_trend(asin, marketplace_id=marketplace_id, days=days)

        return ({
            "status": "success",
            "data": {
                "asin": asin,
                "sku": sku,
                "marketplace_id": marketplace_id,
                "current": {
                    "bsr_rank": listing.get('bsr_rank'),
                    "bsr_category": listing.get('bsr_category'),
                    "bsr_sub_rank": listing.get('bsr_sub_rank'),
                    "bsr_sub_category": listing.get('bsr_sub_category'),
                    "bsr_change_pct": listing.get('bsr_change_pct'),
                    "bsr_trend": listing.get('bsr_trend'),
                },
                "trend": trend
            }
        })

    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Listing BSR Trend] 查询异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500
