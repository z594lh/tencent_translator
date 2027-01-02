"""个人工作区偏好。只存显示选项和菜单编号，不参与用户授权。"""
import json
import re

from core.database import transaction
from core.validation import DomainError

_ACTIONS = {'assistant', 'orders', 'reports', 'sku', 'profile'}
_SKU_WINDOWS = {'1d', '3d', '7d', '14d', '30d'}
_PAGE_SIZES = {
    'businessPageSize': (10, 20, 50),
    'advertisingPageSize': (10, 20, 50),
    'skuSalesPageSize': (10, 20, 50, 100),
    'turnoverPageSize': (10, 20, 50, 100),
    'orderPageSize': (20, 50, 100),
}
_KEYS = {'shortcuts', 'favorites', 'skuWindows', *_PAGE_SIZES}


def _valid(key, value):
    if key == 'shortcuts':
        if not isinstance(value, dict) or not value.keys() <= _ACTIONS:
            return False
        # 空串明确表示停用。仅允许带 Alt 的字母组合，不接管 Ctrl、系统键或常用浏览器菜单键。
        for combo in value.values():
            if combo == '':
                continue
            if not isinstance(combo, str) or len(combo) > 11:
                return False
            if not re.fullmatch(r'Alt\+(Shift\+)?[A-Z]', combo) or combo in {'Alt+D', 'Alt+E', 'Alt+F'}:
                return False
        active = [combo for combo in value.values() if combo]
        if 'assistant' not in value:
            active.append('Alt+J')
        return len(active) == len(set(active))
    if key == 'favorites':
        return (isinstance(value, list) and len(value) <= 6
                and all(type(x) is int and 0 < x <= 2147483647 for x in value)
                and len(set(value)) == len(value))
    if key == 'skuWindows':
        return (isinstance(value, list) and 1 <= len(value) <= len(_SKU_WINDOWS)
                and all(isinstance(x, str) and x in _SKU_WINDOWS for x in value)
                and len(set(value)) == len(value))
    return type(value) is int and value in _PAGE_SIZES.get(key, ())


def read(uid):
    with transaction() as cur:
        cur.execute("SELECT preference_key,value_json FROM user_preferences WHERE user_id=%s", (uid,))
        rows = cur.fetchall()
    values = {}
    for row in rows:
        key = row['preference_key']
        value = json.loads(row['value_json'])
        if _valid(key, value):
            values[key] = value
    return values


def save(uid, patch):
    if not isinstance(patch, dict) or not patch or not patch.keys() <= _KEYS:
        raise DomainError('请选择有效的偏好设置')
    if any(not _valid(key, value) for key, value in patch.items()):
        raise DomainError('偏好设置无效，请检查快捷键冲突、常用页面数量和列表选项')
    # 只覆盖本次提交的设置项，避免订单列表与个人中心互相覆盖。
    with transaction(write=True) as cur:
        for key in sorted(patch):
            encoded = json.dumps(patch[key])
            cur.execute("""INSERT INTO user_preferences(user_id,preference_key,value_json,updated_at)
                           VALUES (%s,%s,%s,UTC_TIMESTAMP(3))
                           ON DUPLICATE KEY UPDATE value_json=%s,updated_at=UTC_TIMESTAMP(3)""",
                        (uid, key, encoded, encoded))
    return patch
