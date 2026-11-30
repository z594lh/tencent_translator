"""利润计算售价统一入口；业务调用service，纯规则验证调用resolve。"""
from .resolver import resolve
from .service import current, day_data, sync, PriceUnavailable

__all__ = ['resolve']
