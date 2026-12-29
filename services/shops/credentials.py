"""只从指定店铺和已启用的凭证组组装 LWA 参数。"""
import os
from typing import Optional, Dict

from services.shops.repository import authorization_row


class AuthorizationError(ValueError):
    """可公开的配置错误，消息中不得包含任何凭据。"""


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
    credentials = {"proxies": _build_proxies(row["proxy_url"])}
    fields = ("client_id", "client_secret") if oauth else ("client_id", "client_secret", "refresh_token")
    for field in fields:
        value = (row[field] or "").strip()
        if not value:
            raise AuthorizationError(f"店铺授权缺少 {api}_{field}")
        credentials[field] = value
    return shop, credentials


def ads_oauth_credentials(shop):
    """发起与回调均复核绑定，防止店铺换绑后用错应用。"""
    current, credentials = authorization(shop["id"], "ads", oauth=True)
    if current["region"] != shop["region"].lower() or any(
        current[k] != shop[k] for k in ("credential_group_id", "seller_id", "marketplace_id")
    ):
        raise AuthorizationError("店铺授权信息已变更，请重新发起授权")
    return credentials
