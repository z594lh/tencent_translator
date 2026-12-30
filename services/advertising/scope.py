"""广告实体归属和账户范围校验。"""
import re
from core.database import get_db_connection


class NegativeError(ValueError):
    def __init__(self, message, code=400):
        super().__init__(message)
        self.code = code


def positive_id(value, label):
    if isinstance(value, bool) or not re.fullmatch(r"[1-9][0-9]{0,18}", str(value or "")):
        raise NegativeError(f"{label} 必须为正整数 ID")
    number = int(value)
    if number > 9223372036854775807:
        raise NegativeError(f"{label} 超出 ID 范围")
    return number


def context(shop_id, campaign_id, ad_group_id=None, scope=None):
    """不信任浏览器传入的店铺/层级，重新验证归属链。"""
    shop_id = positive_id(shop_id, "shop_id")
    campaign_id = positive_id(campaign_id, "campaign_id")
    group = positive_id(ad_group_id, "ad_group_id") if ad_group_id not in (None, "") else None
    level = scope or ("group" if group else "campaign")
    if level not in ("campaign", "group") or (level == "group") != bool(group):
        raise NegativeError("scope 与广告组参数不一致")
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("""SELECT a.campaign_id, a.targeting_type, a.state,
                                a.profile_id, s.ads_profile_id, s.region
                         FROM amazon_ads_campaigns a JOIN amazon_shops s ON s.id=a.shop_id
                         WHERE a.shop_id=%s AND a.campaign_id=%s AND s.status=1""",
                      (shop_id, campaign_id))
            campaign = c.fetchone()
            if not campaign or str(campaign['profile_id']) != str(campaign['ads_profile_id']):
                raise NegativeError("活动不属于所选店铺或广告账户已变更，请重新同步", 404)
            if group:
                c.execute("SELECT ad_group_id FROM amazon_ads_ad_groups WHERE campaign_id=%s AND ad_group_id=%s",
                          (campaign_id, group))
                if not c.fetchone():
                    raise NegativeError("广告组不属于当前活动", 404)
        return dict(shop_id=shop_id, campaign_id=campaign_id, ad_group_id=group,
                    scope=level, campaign=campaign)
    finally:
        conn.close()


# 写入前核对真实父活动，避免外部接口拒绝前后写错本地实体或审计。
_ENTITIES = {
    'campaign_id': ('campaigns','campaign_id'), 'ad_group_id': ('ad_groups','ad_group_id'),
    'target_id': ('targets','target_id'), 'keyword_id': ('keywords','keyword_id'),
    'ad_id': ('product_ads','ad_id'),
}


def owns_entity(shop, key, identifier):
    table,column = _ENTITIES[key]
    with get_db_connection() as db, db.cursor() as cur:
        cur.execute(f"""SELECT 1 FROM amazon_ads_{table} e JOIN amazon_ads_campaigns a
            ON a.campaign_id=e.campaign_id JOIN amazon_shops s ON s.id=a.shop_id
            WHERE a.shop_id=%s AND e.{column}=%s AND s.status=1 AND s.ads_profile_id=a.profile_id""",
                    (shop,identifier))
        return bool(cur.fetchone())


def owns_groups(shop, pairs):
    """批量创建前同时核对活动、组和本站广告档案。"""
    try:
        required = {(positive_id(c,'活动'),positive_id(g,'广告组')) for c,g in pairs}
        shop = positive_id(shop,'店铺')
    except NegativeError:
        return False
    if not required:
        return False
    with get_db_connection() as db, db.cursor() as cur:
        cur.execute("""SELECT a.campaign_id,g.ad_group_id FROM amazon_ads_ad_groups g
            JOIN amazon_ads_campaigns a ON a.campaign_id=g.campaign_id
            JOIN amazon_shops s ON s.id=a.shop_id AND s.status=1 AND s.ads_profile_id=a.profile_id
            WHERE a.shop_id=%s AND (a.campaign_id,g.ad_group_id) IN %s""",(shop, tuple(sorted(required))))
        return {(int(r['campaign_id']),int(r['ad_group_id'])) for r in cur.fetchall()} == required
