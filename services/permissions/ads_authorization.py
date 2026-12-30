"""跨浏览器广告授权。只存一次性状态摘要，凭证交换前后都核对授权边界。"""
import hashlib
import json
import secrets

from .assignments import transaction
from .shop_scope import resolve
from .authority import active_codes
from services.shops import vault


def _digest(value):
    return hashlib.sha256(value.encode('utf8')).digest()


def _scope(shop):
    keys = ('id', 'credential_group_id', 'seller_id', 'region', 'marketplace_id',
            'ads_refresh_token', 'ads_profile_id', 'client_id', 'client_secret')
    return _digest(json.dumps([shop.get(k) for k in keys], default=str))


def snapshot(actor, shop, credentials):
    """绑定授权前的应用和广告配置，禁止延迟回调覆盖已更新的配置。"""
    scope = _scope(dict(shop, client_id=credentials['client_id'], client_secret=credentials['client_secret']))
    return dict(actor_id=actor, shop_id=shop['id'], shop_scope=scope)


def issue(actor, shop, lifetime, credentials):
    state = secrets.token_urlsafe(32)
    with transaction() as cur:
        cur.execute('DELETE FROM ads_oauth_states WHERE expires_at<=UTC_TIMESTAMP() LIMIT 500')
        cur.execute('''INSERT INTO ads_oauth_states (state_hash,actor_id,shop_id,shop_scope,expires_at)
                       VALUES (%s,%s,%s,%s,TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP()))''',
                    (_digest(state), actor, shop['id'], snapshot(actor, shop, credentials)['shop_scope'], lifetime))
    return state


def _authorized(cur, entry, lock=False):
    if 'shops:edit' not in active_codes(cur, entry.get('actor_id'), lock=lock):
        return None
    if not resolve(cur,entry['actor_id']).allows(entry['shop_id']):
        return None
    cur.execute('''SELECT s.id,s.shop_name,s.credential_group_id,s.seller_id,s.region,s.marketplace_id,
                          s.ads_refresh_token,s.ads_profile_id,TRIM(g.ads_client_id) AS client_id,
                          TRIM(g.ads_client_secret) AS client_secret
                   FROM amazon_shops s
                   JOIN amazon_credential_groups g ON g.id=s.credential_group_id AND g.status=1
                   WHERE s.id=%s AND s.status=1
                     AND COALESCE(TRIM(g.ads_client_id),'') <> ''
                     AND COALESCE(TRIM(g.ads_client_secret),'') <> '' ''' + (' FOR UPDATE' if lock else ''), (entry['shop_id'],))
    shop = cur.fetchone()
    if shop:
        shop['client_secret'] = vault.reveal(shop['client_secret'], vault.app_scope(shop['credential_group_id'], 'ads'))
    if not shop or _scope(shop) != entry['shop_scope']:
        return None
    return shop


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


def save_token(entry, token, profile_id):
    if not token or not profile_id:
        return False
    with transaction() as cur:
        # 外部请求期间不占数据库锁。提交前与委派变更按相同顺序串行。
        shop = _authorized(cur, entry, lock=True)
        if not shop:
            return False
        token = vault.seal(token, vault.token_scope(shop, 'ads'))
        cur.execute('''UPDATE amazon_shops SET ads_refresh_token=%s, ads_profile_id=%s
                       WHERE id=%s''', (token, profile_id, entry['shop_id']))
        return True
