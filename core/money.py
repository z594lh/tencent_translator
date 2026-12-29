"""有限数值和币种小数位处理。调用方决定何时舍入，成本及原始流水保留各自精度。"""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP


def number(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def money(value, currency='USD'):
    digits = 0 if currency in ('JPY','KRW','VND','CLP') else 3 if currency in ('BHD','KWD','OMR','JOD','TND') else 2
    return value.quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP)
