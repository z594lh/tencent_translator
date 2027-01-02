"""广告账户、活动列表及活动设置。"""
from services.permissions.shop_scope import current as shop_scope
import json
from core.database import get_db_connection
from services.shops.clients import get_ads_api_client
from services.shops import markets
from services.advertising import queries
from services.advertising.operations import _log_operation
from services.advertising.placements import _PLACEMENT_FIX


def list_accounts():
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute(f"""
                SELECT s.id AS shop_id, s.shop_name, s.marketplace_id, s.region, s.is_default,
                       cg.group_name
                FROM amazon_shops s
                LEFT JOIN amazon_credential_groups cg ON s.credential_group_id = cg.id
                WHERE {shop_scope().condition('s.id')} AND s.status = 1 AND s.ads_profile_id IS NOT NULL AND s.ads_profile_id <> 0 AND s.ads_refresh_token IS NOT NULL AND s.ads_refresh_token != ''
                ORDER BY cg.group_name, s.shop_name
            """)
            shops = c.fetchall()
        groups = {}
        extra = markets.overrides()
        for s in shops:
            site = markets.accounting(s['marketplace_id'], extra)
            gn = s["group_name"] or "默认"
            if gn not in groups:
                groups[gn] = []
            groups[gn].append({
                "shop_id": s["shop_id"],
                "shop_name": s["shop_name"],
                "is_default": s["is_default"],
                "timezone": str(site[0]) if site else 'UTC',
                "currency": site[1] if site else '',
                "marketplace_id": s["marketplace_id"],
                "region": s["region"],
            })
        return ({"status": "success", "data": groups})
    finally:
        conn.close()


def list_campaigns(query_args):
    return queries.listing('campaign', query_args)


def campaign_detail(campaign_id, args):
    return queries.detail(args, campaign_id=campaign_id)


def update_campaign(json_body, campaign_id):
    body = json_body or {}
    print(f"[CPC] PUT /campaigns/{campaign_id} body keys={list(body.keys())} dailyBudget={body.get('dailyBudget')!r} state={body.get('state')!r} bidding_keys={list(body.get('bidding',{}).keys())}")
    shop_id = body.get("shop_id")
    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400

    try:
        client = get_ads_api_client(int(shop_id))
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 400

    updates = {}
    for key in ("state", "dailyBudget", "startDate", "endDate"):
        if key in body:
            v = body[key]
            if key == "state":
                print(f"[CPC] update_campaign {campaign_id} state={v!r}")
            if key == "dailyBudget" and v is not None:
                try:
                    v = float(v)
                except (ValueError, TypeError):
                    return ({"status": "error", "message": "dailyBudget 必须是数字"}), 400
            updates[key] = v
    if "bidding" in body:
        bidding = body["bidding"]
        # 纠正常见错误枚举值
        for pb in bidding.get("placementBidding", []):
            wrong = pb.get("placement", "")
            if wrong in _PLACEMENT_FIX:
                pb["placement"] = _PLACEMENT_FIX[wrong]
        strategy = bidding.get("strategy", "")
        if strategy == "FIXED":
            bidding["strategy"] = "MANUAL"
        updates["bidding"] = bidding

    if not updates:
        return ({"status": "error", "message": "无更新字段"}), 400

    # v3 API PUT 不支持 ARCHIVED，软归档：对 Amazon 发 PAUSED，本地存 archived
    api_updates = dict(updates)
    db_state = updates.get("state")
    if db_state and str(db_state).lower() == "archived":
        api_updates["state"] = "PAUSED"

    try:
        client.update_campaign(campaign_id, api_updates)
    except Exception as e:
        _log_operation(shop_id, campaign_id, "campaign", campaign_id,
                       f"更新失败: {updates}", status=0, error_message=str(e))
        return ({"status": "error", "message": str(e)}), 500

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            set_parts, vals = [], []
            if "state" in updates:
                set_parts.append("state = %s"); vals.append(updates["state"] if db_state else updates["state"])
            if "dailyBudget" in updates:
                set_parts.append("daily_budget = %s"); vals.append(float(updates["dailyBudget"]))
            if "startDate" in updates:
                set_parts.append("start_date = %s"); vals.append(updates["startDate"])
            if "endDate" in updates:
                set_parts.append("end_date = %s"); vals.append(updates["endDate"])
            if "bidding" in updates:
                set_parts.append("bidding = %s"); vals.append(json.dumps(updates["bidding"]))
            if set_parts:
                vals.append(campaign_id)
                c.execute(f"UPDATE amazon_ads_campaigns SET {', '.join(set_parts)} WHERE campaign_id = %s", vals)
        conn.commit()
    finally:
        conn.close()

    _log_operation(shop_id, campaign_id, "campaign", campaign_id, f"更新成功: {updates}")
    return ({"status": "success", "message": "更新成功"})
