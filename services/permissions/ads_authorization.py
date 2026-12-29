"""跨浏览器广告授权。只存一次性状态摘要，凭证交换前后都核对授权边界。"""
import hashlib
import json
import secrets

from .assignments import transaction
from .authority import effective


def _digest(value):
    return hashlib.sha256(value.encode('utf8')).digest()


def _scope(shop):
    keys = ('id', 'credential_group_id', 'seller_id', 'region', 'marketplace_id')
    return _digest(json.dumps([shop[k] for k in keys], default=str))


def issue(actor, shop, lifetime):
    state = secrets.token_urlsafe(32)
    with transaction() as cur:
        cur.execute('DELETE FROM ads_oauth_states WHERE expires_at<=UTC_TIMESTAMP() LIMIT 500')
        cur.execute('''INSERT INTO ads_oauth_states (state_hash,actor_id,shop_id,shop_scope,expires_at)
                       VALUES (%s,%s,%s,%s,TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP()))''',
                    (_digest(state), actor, shop['id'], _scope(shop), lifetime))
    return state


def _authorized(cur, entry, lock=False):
    cur.execute('''SELECT s.id,s.shop_name,s.credential_group_id,s.seller_id,s.region,s.marketplace_id
                   FROM amazon_shops s
                   JOIN amazon_credential_groups g ON g.id=s.credential_group_id AND g.status=1
                   WHERE s.id=%s AND s.status=1
                     AND COALESCE(TRIM(g.ads_client_id),'') <> ''
                     AND COALESCE(TRIM(g.ads_client_secret),'') <> '' ''' + (' FOR UPDATE' if lock else ''), (entry['shop_id'],))
    shop = cur.fetchone()
    if not shop or _scope(shop) != entry['shop_scope']:
        return None
    cur.execute("SELECT id FROM users WHERE id=%s AND status=1 AND account_type='human'", (entry['actor_id'],))
    if cur.fetchone() and any(p['code'] == 'shops:edit' for p in effective(cur, entry['actor_id'])):
        return shop
    return None


def consume(state):
    if not isinstance(state, str) or len(state) != 43:
        return None
    with transaction() as cur:
        cur.execute('''SELECT shop_id,actor_id,shop_scope FROM ads_oauth_states
                       WHERE state_hash=%s AND expires_at>UTC_TIMESTAMP() FOR UPDATE''', (_digest(state),))
        entry = cur.fetchone()
        if not entry:
            return None
        cur.execute('DELETE FROM ads_oauth_states WHERE state_hash=%s', (_digest(state),))
        shop = _authorized(cur, entry)
        if shop:
            return entry, shop


def save_token(entry, token, profile_id=None):
    with transaction() as cur:
        # 外部请求期间不占数据库锁。提交前与委派变更按相同顺序串行。
        cur.execute('SELECT id FROM roles ORDER BY id FOR UPDATE')
        cur.fetchall()
        if not _authorized(cur, entry, lock=True):
            return False
        if profile_id is None:
            cur.execute('UPDATE amazon_shops SET ads_refresh_token=%s WHERE id=%s', (token, entry['shop_id']))
        else:
            # 自动匹配前可能发生重新授权，不能覆盖其他授权的账户。
            cur.execute('''UPDATE amazon_shops SET ads_profile_id=%s
                           WHERE id=%s AND BINARY ads_refresh_token=%s''', (profile_id, entry['shop_id'], token))
            if not cur.rowcount:
                cur.execute('''SELECT id FROM amazon_shops WHERE id=%s AND BINARY ads_refresh_token=%s
                               AND ads_profile_id=%s''', (entry['shop_id'], token, profile_id))
                return bool(cur.fetchone())
        return True
