"""授权回调后的广告账户匹配。"""
from services.permissions import ads_authorization
from services.shops.repository import get_shop_by_id


def try_autofill_profile(entry, token):
    shop_id = entry['shop_id']
    try:
        from services.shops.clients import get_ads_api_client as _get_ac
        client = _get_ac(shop_id)
        profiles = client.list_profiles() or []
        shop = get_shop_by_id(shop_id)
        mp = (shop or {}).get("marketplace_id")
        matches = [p for p in profiles if isinstance(p, dict) and (p.get("accountInfo") or {}).get("marketplaceStringId") == mp]
        if len(matches) == 1:
            pid = matches[0].get("profileId")
            if not ads_authorization.save_token(entry, token, profile_id=str(pid)):
                return "授权状态已变化，未自动设置广告账户。"
            return f"已自动匹配并保存 profileId={pid}。"
        if profiles:
            return f"获取到 {len(profiles)} 个广告账户，未能按当前 marketplace 唯一匹配，请手动选择。"
        return "未获取到广告账户(profile)。"
    except Exception:
        return "授权已保存，自动获取广告账户失败，请手动选择。"
