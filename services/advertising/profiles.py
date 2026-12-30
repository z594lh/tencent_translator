"""广告账户接入。只允许本卖家在本站点的 Seller Profile。"""
from core.validation import DomainError
from integrations.amazon.ads import AmazonAdsApiClient, exchange_authorization_code
from services.incident_center.business import sync_result
from services.permissions import ads_authorization
from services.shops.credentials import ads_oauth_credentials
from services.shops.markets import REGION_BY_MARKETPLACE
from services.shops.repository import get_shop_by_id
from services.shops import vault


def _record(shop, stage, error=None):
    sync_result('shops', stage, '店铺广告授权验证失败', shop['id'], error is not None,
                error=error, market=shop['marketplace_id'],
                scope=(shop['seller_id'], shop['region'], shop['credential_group_id']))


def _matches(shop, profiles):
    matches = {}
    for p in profiles:
        info = p.get('accountInfo') if isinstance(p, dict) else None
        if not isinstance(info, dict) or info.get('type') != 'seller':
            continue
        if info.get('id') != shop['seller_id'] or info.get('marketplaceStringId') != shop['marketplace_id']:
            continue
        pid = str(p.get('profileId') or '')
        if pid.isascii() and pid.isdecimal() and len(pid) <= 32 and int(pid) > 0:
            # Profile ID 可能超出浏览器整数精度。
            matches[pid] = dict(profileId=pid, countryCode=p.get('countryCode'),
                                accountInfo={k: info.get(k) for k in ('type','marketplaceStringId','id','name')})
    return matches


def _fetch(shop, creds, token):
    if REGION_BY_MARKETPLACE.get(shop['marketplace_id']) != shop['region']:
        raise DomainError('店铺区域和站点不一致，请先核对配置')
    if not token:
        raise DomainError('请先完成广告授权')
    client = AmazonAdsApiClient(**creds, refresh_token=token, region=shop['region'])
    profiles = client.list_profiles()
    if not isinstance(profiles, list):
        raise ValueError()
    return _matches(shop, profiles)


def _save(entry, token, pid):
    if not ads_authorization.save_token(entry, token, pid):
        raise DomainError('人员权限或店铺授权已变化，未覆盖现有配置，请刷新后重试', 409)


def complete(entry, shop, code, redirect_uri):
    creds = ads_oauth_credentials(shop)
    if entry['shop_scope'] != ads_authorization.snapshot(entry['actor_id'], shop, creds)['shop_scope']:
        raise DomainError('应用配置已更新，请重新发起授权')
    try:
        token = exchange_authorization_code(code, redirect_uri, creds)
        if not isinstance(token, str) or not token.strip():
            raise ValueError()
        matches = _fetch(shop, creds, token)
    except Exception as exc:
        _record(shop, 'ads_connect', exc)
        raise DomainError('未能换取授权或读取广告账户。原配置已保留，请核对应用和回调地址后重新发起') from None
    pid = shop.get('ads_profile_id')
    if len(matches) == 1:
        pid = next(iter(matches))
    if pid not in matches:
        exc = DomainError('无法唯一匹配本卖家和站点的广告账户，未保存。请核对登录的卖家及广告权限')
        _record(shop, 'ads_connect', exc)
        raise exc
    _save(entry, token, pid)
    _record(shop, 'ads_connect')


def inspect_accounts(shop_id, actor, pid=None):
    shop = get_shop_by_id(shop_id)
    if not shop:
        raise DomainError('店铺不存在或已停用', 404)
    creds = ads_oauth_credentials(shop)
    token = vault.reveal(shop['ads_refresh_token'], vault.token_scope(shop, 'ads'))
    entry = ads_authorization.snapshot(actor, shop, creds)
    try:
        matches = _fetch(shop, creds, token)
    except DomainError:
        raise
    except Exception as exc:
        _record(shop, 'ads_profiles', exc)
        raise DomainError('无法读取广告账户，请检查授权或稍后重试', 424) from None
    if not matches:
        exc = DomainError('该授权下未找到对应卖家和站点的广告账户，请重新授权')
        _record(shop, 'ads_profiles', exc)
        raise exc
    if pid is not None:
        if pid not in matches:
            raise DomainError('请选择当前卖家和站点下的有效账户')
        _save(entry, token, pid)
    _record(shop, 'ads_profiles')
    return list(matches.values())
