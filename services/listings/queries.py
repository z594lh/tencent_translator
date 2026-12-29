"""刊登列表、详情与排名。"""
from services.listings.bsr import get_bsr_trend
from services.listings.search import search_listings
from services.listings.repository import _get_listing_detail_from_db
from services.shops.scope import _require_shop_id


def get_listings(query_args, actor_id=None, *, can_price=False):
    """
    从数据库分页查询 Listing 列表
    查询参数（必填）:
        shop_id       - 店铺ID，工作台显式传 all 时查询所有启用店铺
    查询参数（可选）:
        sku           - 按 SKU 精确筛选
        asin          - 按 ASIN 筛选
        product_type  - 按商品类型筛选
        status        - 按状态筛选（如 DISCOVERABLE）
        parent_sku    - 按父 SKU 筛选
        keyword       - 标题、品牌、产品名、SKU、ASIN、FNSKU 或批量编码
        workspace     - 1 返回负责人、分组、分类计数和链接
        listing_id    - SKU 下拉选中的刊登，跨店同名时也只定位一条
        suggest       - 1 按主键倒序返回最多 20 条候选，before_id 用于继续加载
        group         - family 按同父体分页，默认按 SKU
        page          - 页码，默认 1
        page_size     - 每页数量，默认 20
    """
    try:
        combined = query_args.get('workspace') == '1' and query_args.get('shop_id') == 'all'
        shop_id = None if combined else _require_shop_id(query_args)
        result = search_listings(shop_id, query_args, actor_id, can_price=can_price)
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

        listing = _get_listing_detail_from_db(shop_id=shop_id, sku=sku, rank_only=True)
        if not listing:
            return ({"status": "error", "message": "Listing 不存在"}), 404

        asin = (listing.get('asin') or '').strip()
        if not asin:
            return ({"status": "error", "message": "该 Listing 没有 ASIN"}), 400

        marketplace_id = listing.get('marketplace_id')
        if not marketplace_id:
            raise ValueError('缺少站点信息，请核对店铺配置')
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
