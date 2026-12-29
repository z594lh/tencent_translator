"""经营、广告和仓储报表共用的分页、店铺过滤及数值转换。"""
from decimal import Decimal


def _to_json_serializable(obj):
    """
    将数据库返回值转为 JSON 可序列化格式

    简介: 递归处理 dict/list/Decimal/datetime 类型。
    """
    if isinstance(obj, dict):
        return {k: _to_json_serializable(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_to_json_serializable(v) for v in obj]
    if isinstance(obj, Decimal):
        return float(obj)
    if hasattr(obj, 'strftime'):
        return obj.strftime('%Y-%m-%d %H:%M:%S')
    return obj


def _parse_pagination(query_args):
    """
    解析分页参数

    简介: 从 query_args 读取 page/page_size，带边界校验。
    返回: (page, page_size)
    """
    try:
        page = int(query_args.get('page', 1))
        page_size = int(query_args.get('page_size', 20))
    except (ValueError, TypeError):
        page, page_size = 1, 20
    if page < 1:
        page = 1
    if page_size < 1:
        page_size = 20
    if page_size > 500:
        page_size = 500
    return page, page_size


def _get_shop_id_optional(query_args):
    """
    从请求参数中读取可选的 shop_id

    简介: 不存在或格式错误时返回 None，表示不过滤。
    """
    shop_id = query_args.get('shop_id', '').strip() or None
    if shop_id is None:
        return None
    try:
        return int(shop_id)
    except ValueError:
        return None


def _marketplace_currency(marketplace_id):
    """
    根据 marketplace_id（如 US-xxx）或 region 推断币种，未知时默认 USD。
    """
    mp = (marketplace_id or '').upper()
    region = mp.split('-')[0] if '-' in mp else mp
    mapping = {
        'US': 'USD', 'GB': 'GBP', 'JP': 'JPY', 'CA': 'CAD', 'MX': 'MXN',
        'BR': 'BRL', 'AU': 'AUD', 'AE': 'AED', 'SA': 'SAR', 'SG': 'SGD',
        'PL': 'PLN', 'SE': 'SEK', 'TR': 'TRY', 'EG': 'EGP',
    }
    # 欧洲统一使用欧元
    eu = {'AT', 'BE', 'DE', 'ES', 'FR', 'IT', 'NL', 'IE', 'LU', 'FI', 'SE'}
    if region in eu:
        return 'EUR'
    return mapping.get(region, 'USD')
