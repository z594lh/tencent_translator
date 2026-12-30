"""新凭证按部署、用途和所属应用或卖家站点封装。已有明文只读兼容。"""
import base64
import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from core.validation import DomainError


PREFIX = 'erp1:'


def _box(context):
    try:
        key = base64.b64decode(os.getenv('ERP_SHOP_KEY', ''), validate=True)
    except ValueError:
        key = b''
    if len(key) != 32:
        raise DomainError('请管理员配置 ERP_SHOP_KEY 后再保存或使用加密授权', 409)
    return AESGCM(key), context.encode()


def seal(value, context):
    cipher, aad = _box(context)
    nonce = os.urandom(12)
    payload = nonce + cipher.encrypt(nonce, value.encode(), aad)
    return PREFIX + base64.b64encode(payload).decode()


def reveal(value, context):
    if not value or not value.startswith(PREFIX):
        return value
    cipher, aad = _box(context)
    try:
        payload = base64.b64decode(value[len(PREFIX):], validate=True)
        return cipher.decrypt(payload[:12], payload[12:], aad).decode()
    except (ValueError, InvalidTag):
        raise DomainError('凭证完整性检查失败，请管理员核对授权密钥和应用绑定', 500) from None


def app_scope(group, api):
    return f'app:{group}:{api}'


def token_scope(shop, api):
    return f"shop:{shop['credential_group_id']}:{shop['seller_id']}:{shop['marketplace_id']}:{api}"
