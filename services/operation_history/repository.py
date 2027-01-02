"""运营历史只读访问。同一快照内先取索引行，详情仅加载当前页。"""
from services.advertising.history.service import operation_conditions
from services.advertising.queries import REPORT_SCOPE
from services.listings.history import history_scope
from core.validation import DomainError


def listings(cur, store, sku, lo, hi):
    where, values = history_scope(store.id, sku, store.market, store.credential, store.region)
    cur.execute("""SELECT id,requested_at,actor_user_id,actor_name,operation_type,change_summary,
        write_status,verification_status,JSON_UNQUOTE(JSON_EXTRACT(audit_context_json,'$.source')) AS origin,
        JSON_UNQUOTE(JSON_EXTRACT(audit_context_json,'$.confirmation_id')) AS confirmed
        FROM amazon_listing_change_history WHERE """ + ' AND '.join(where) +
        ' AND requested_at >= %s AND requested_at < %s', [*values, lo, hi])
    return cur.fetchall()


def active_profile(cur, store):
    cur.execute("""SELECT ads_profile_id FROM amazon_shops WHERE id=%s AND status=1 AND region=%s
        AND credential_group_id=%s AND marketplace_id=%s""",
        (store.id, store.region, store.credential, store.market))
    profile = (cur.fetchone() or {}).get('ads_profile_id')
    if not profile or str(profile) == '0':
        return None
    cur.execute("""SELECT COUNT(*) AS n FROM amazon_shops WHERE status=1 AND region=%s
                   AND ads_profile_id=%s""", (store.region, profile))
    if cur.fetchone()['n'] != 1:
        raise DomainError('广告账户绑定不唯一，暂不能查询运营历史', 409)
    return str(profile)


def products(cur, store, profile, sku):
    # 仅取目标 SKU 关联活动的全部推广商品，用于识别共享范围。子表无 shop_id。
    cur.execute("""SELECT c.campaign_id,c.name,p.ad_group_id,p.ad_id,p.sku
        FROM amazon_ads_campaigns c JOIN amazon_ads_product_ads p ON p.campaign_id=c.campaign_id
        WHERE c.shop_id=%s AND c.profile_id=%s AND EXISTS (
            SELECT 1 FROM amazon_ads_product_ads own WHERE own.campaign_id=c.campaign_id
            AND own.sku=%s AND BINARY own.sku=BINARY %s)""", (store.id, profile, sku, sku))
    return cur.fetchall()


def reports(cur, store, sku, start, end, current_campaigns):
    # 历史归属按当天报告判断，不能拿别的日期补齐。保留已从当前实体表移除的活动。
    cur.execute(f"""SELECT r.report_date,r.campaign_id,r.ad_group_id,r.ad_id,r.advertised_sku AS sku,
               r.campaign_name
        FROM amazon_ads_raw_reports r
        WHERE r.shop_id=%s AND r.report_type='spAdvertisedProduct'
          AND r.report_date BETWEEN %s AND %s AND {REPORT_SCOPE}
          AND (r.campaign_id IN %s OR r.campaign_id IN (
            SELECT x.campaign_id FROM amazon_ads_raw_reports x
            WHERE x.shop_id=%s AND x.report_type='spAdvertisedProduct' AND x.report_date BETWEEN %s AND %s
            AND BINARY x.advertised_sku=BINARY %s))""",
        (store.id, start, end, tuple(current_campaigns) or (None,), store.id, start, end, sku))
    return cur.fetchall()


def changes(cur, store, profile, campaigns, sku, lo, hi):
    # 已移除的推广商品可能连活动都不在快照中，仍应保留操作时明确记录的 SKU。
    saved = "JSON_EXTRACT(local_payload,'$.sku')"
    saved_sku = f"IF(entity_type='AD' AND JSON_TYPE({saved})='STRING',JSON_UNQUOTE({saved}),NULL)"
    where = ['shop_id=%s', 'credential_group_id=%s', 'region=%s', 'marketplace_id=%s', 'profile_id=%s',
             'event_time_ms >= %s', 'event_time_ms < %s', 'merged_into_id IS NULL',
             f"(campaign_id IN %s OR (entity_type='AD' AND BINARY {saved_sku}=BINARY %s))"]
    params = [store.id, store.credential, store.region, store.market, profile, lo, hi, tuple(campaigns) or (None,), sku]
    operation_conditions(where, params)
    cur.execute(f"""SELECT id,campaign_id,ad_group_id,entity_type,entity_id,event_time_ms,
        operator_id,operator_name,source,{saved_sku} AS saved_sku
        FROM amazon_ads_history WHERE """ + ' AND '.join(where), params)
    return cur.fetchall()


def ad_page(cur, store, profile, ids):
    if not ids:
        return ()
    cur.execute("""SELECT id,entity_type,entity_id,campaign_id,ad_group_id,entity_name,change_type,
        previous_value,new_value,event_time_ms,metadata,source,sync_status,write_status,operator_name,
        local_started_ms,platform_time_ms,match_method,error_message,local_before,local_after,audit_context_json
        FROM amazon_ads_history WHERE shop_id=%s AND region=%s AND marketplace_id=%s
        AND credential_group_id=%s AND profile_id=%s AND merged_into_id IS NULL AND id IN %s""",
        (store.id, store.region, store.market, store.credential, profile, tuple(ids)))
    return cur.fetchall()
