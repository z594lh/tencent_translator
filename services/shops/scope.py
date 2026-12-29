"""订单和 Listing 共用的店铺参数解析。"""



def _require_shop_id(query_args) -> int:
    """强制获取 shop_id，不传则抛异常"""
    shop_id = query_args.get('shop_id', '').strip() or None
    if not shop_id:
        raise ValueError("缺少必要参数: shop_id")
    try:
        return int(shop_id)
    except ValueError:
        raise ValueError("shop_id 必须是整数")


def _require_shop_id_from_body(data: dict) -> int:
    """从请求体中强制获取 shop_id，不传则抛异常"""
    shop_id = data.get('shop_id')
    if shop_id is None or shop_id == '':
        raise ValueError("缺少必要参数: shop_id")
    try:
        return int(shop_id)
    except (ValueError, TypeError):
        raise ValueError("shop_id 必须是整数")
