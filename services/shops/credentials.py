"""只从指定店铺和已启用的凭证组组装 LWA 参数。"""
from services.permissions.shop_scope import current as shop_scope
import os
import re
from urllib.parse import urlsplit
from . import vault
from typing import Optional, Dict

from services.shops.repository import authorization_row


class AuthorizationError(ValueError):
    """可公开的配置错误，消息中不得包含任何凭据。"""


def callback_url():
    """沿用已有回调，其他域名请显式指定。"""
    value = os.getenv('AMAZON_ADS_REDIRECT_URI', '').strip()
    if not value:
        return 'https://api.zhongyuwen.cn/api/amazon/ads/callback'
    try:
        target = urlsplit(value)
        if (target.scheme == 'https' and target.hostname and not target.username and not target.password
                and target.path == '/api/amazon/ads/callback' and not target.query and not target.fragment):
            return value
    except ValueError:
        pass
    return None


def network_options():
    """仅展示服务器预置别名，禁止浏览器提供任意连接地址。"""
    return sorted(name[10:] for name in os.environ if re.fullmatch('ERP_PROXY_[A-Z0-9_]{1,40}', name))


def route_url(alias):
    if not isinstance(alias, str) or alias not in network_options():
        raise AuthorizationError('专用网络出口未配置，请管理员检查服务器设置')
    url = os.getenv('ERP_PROXY_' + alias, '').strip()
    try:
        parsed = urlsplit(url)
        if (parsed.scheme in ('http','https') and parsed.hostname and parsed.port
                and not parsed.query and not parsed.fragment and parsed.path in ('','/')):
            return url
    except ValueError:
        pass
    raise AuthorizationError('专用网络出口配置无效，已停止请求')


def _build_proxies(proxy_url: Optional[str] = None) -> Optional[Dict]:
    """构建 requests 代理字典。

    优先使用凭证组的 proxy_url；为空则回退环境变量 HTTP_PROXY / HTTPS_PROXY。
    """
    if proxy_url:
        return {"http": proxy_url, "https": proxy_url}

    http_proxy = os.getenv("HTTP_PROXY") or os.getenv("http_proxy")
    https_proxy = os.getenv("HTTPS_PROXY") or os.getenv("https_proxy")
    proxies = {}
    if http_proxy:
        proxies["http"] = http_proxy
    if https_proxy:
        proxies["https"] = https_proxy
    return proxies if proxies else None


def authorization(shop_id, api, *, oauth=False):
    """返回非密钥的店铺身份和独立的客户端参数。授权链接阶段尚无广告令牌。"""
    if not str(shop_id).isascii() or not str(shop_id).isdecimal() or len(str(shop_id)) > 10 or int(shop_id) < 1:
        raise AuthorizationError("店铺 ID 必须是正整数")
    if not oauth:
        shop_scope().require(shop_id)
    row = authorization_row(int(shop_id), api)
    if not row:
        raise AuthorizationError("店铺不存在或已停用")
    if not row["active_group_id"]:
        raise AuthorizationError("店铺未绑定有效的凭证组或凭证组已停用")
    region = (row["region"] or "").strip().lower()
    if region not in ("na", "eu", "fe"):
        raise AuthorizationError("店铺区域必须是 na、eu 或 fe")
    shop = {key: row[key] for key in ("id", "shop_name", "seller_id", "marketplace_id",
                                      "credential_group_id", "ads_profile_id")}
    shop["region"] = region
    if not all((shop[k] or "").strip() for k in ("seller_id", "marketplace_id")):
        raise AuthorizationError("店铺缺少卖家或站点信息")
    return shop, client_parameters(row, api, oauth=oauth)


def client_parameters(row, api, *, oauth=False):
    """接入检查与已绑定的业务客户端复用相同参数。"""
    mode = row.get(api + '_mode')
    if mode is not None and mode != {'sp':'private', 'ads':'direct'}[api]:
        raise AuthorizationError('当前实例仅开放企业自用接入，第三方应用暂未开放')
    route = row.get('proxy_ref')
    credentials = {"proxies": _build_proxies(route_url(route) if route else row["proxy_url"])}
    group = row.get('credential_group_id') or row['id']
    fields = ("client_id", "client_secret") if oauth else ("client_id", "client_secret", "refresh_token")
    for field in fields:
        value = (row[field] or "").strip()
        if not value:
            raise AuthorizationError(f"店铺授权缺少 {api}_{field}")
        if field == 'client_secret':
            value = vault.reveal(value, vault.app_scope(group, api))
        if field == 'refresh_token':
            value = vault.reveal(value, vault.token_scope(row, api))
        credentials[field] = value
    return credentials


def ads_oauth_credentials(shop):
    """发起与回调均复核绑定，防止店铺换绑后用错应用。"""
    current, credentials = authorization(shop["id"], "ads", oauth=True)
    if current["region"] != shop["region"].lower() or any(
        current[k] != shop[k] for k in ("credential_group_id", "seller_id", "marketplace_id")
    ):
        raise AuthorizationError("店铺授权信息已变更，请重新发起授权")
    return credentials
