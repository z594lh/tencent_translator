"""跨模型、审计和工具使用同一份稳定编码。"""
from decimal import Decimal
import hashlib
import json


def encode(value):
    """金额保留十进制字符串；日期保持ISO，不把大整数ID交给浮点数。"""
    if isinstance(value, Decimal):
        return str(value)
    if hasattr(value, 'isoformat'):
        return value.isoformat()
    raise TypeError('不支持的事实类型')


def dumps(value):
    return json.dumps(value, ensure_ascii=False, default=encode, sort_keys=True, separators=(',', ':'))


def digest(value):
    return hashlib.sha256(dumps(value).encode('utf-8')).hexdigest()
