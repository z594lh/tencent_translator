"""卖家精灵页面和恢复任务共用的参数校验。"""
import re
from datetime import date, datetime, timezone


class PortalError(ValueError):
    def __init__(self, message, code=400):
        super().__init__(message)
        self.code = code


def integer(value, label, low=1, high=100000):
    if isinstance(value, bool) or not re.fullmatch(r'-?\d{1,12}', str(value)) or not low <= int(value) <= high:
        raise PortalError(label + '无效')
    return int(value)


def asin_value(value):
    value = str(value or '').strip().upper()
    if not re.fullmatch(r'[A-Z0-9]{10}', value): raise PortalError('ASIN须为10位英文字母或数字')
    return value


def iso(value):
    if isinstance(value, datetime): return value.replace(tzinfo=timezone.utc).isoformat()
    return value.isoformat() if isinstance(value,date) else value
