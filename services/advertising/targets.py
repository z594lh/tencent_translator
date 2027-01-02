"""商品定向与自动投放。"""
from core.database import get_db_connection
from services.advertising import display as ads_display
from services.shops.clients import get_ads_api_client
from services.advertising import queries
from services.advertising.operations import _log_operation


def list_targets(query_args, only_auto=False):
    params = dict(query_args)
    params['auto_only'] = only_auto
    response = queries.listing('target', params)
    if isinstance(response, dict):
        for item in response['data']['list']:
            expression = item.get('resolved_expression')
            item['resolved_expression_label'] = ads_display.auto_label(expression) or expression
            item['state_label'] = ads_display.STATES.get(str(item.get('state') or '').upper(), item.get('state'))
    return response


def update_target(json_body, target_id):
    body = json_body or {}
    shop_id = body.get("shop_id")
    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400

    updates = {k: v for k, v in body.items() if k in ("state", "bid")}
    if updates.get("bid") is not None:
        updates["bid"] = float(updates["bid"])
    if not updates:
        return ({"status": "error", "message": "无更新字段"}), 400

    db_state = updates.get("state")
    api_updates = dict(updates)
    if db_state and str(db_state).lower() == "archived":
        api_updates["state"] = "PAUSED"

    try:
        client = get_ads_api_client(int(shop_id))
        client.update_target(target_id, api_updates)
    except Exception as e:
        _log_operation(shop_id, 0, "target", target_id,
                       f"更新失败: {updates}", status=0, error_message=str(e))
        return ({"status": "error", "message": str(e)}), 500

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            set_parts, vals = [], []
            if "state" in updates:
                set_parts.append("state = %s"); vals.append(updates["state"] if db_state else updates["state"])
            if "bid" in updates:
                set_parts.append("bid = %s"); vals.append(float(updates["bid"]))
            if set_parts:
                vals.append(target_id)
                c.execute(f"UPDATE amazon_ads_targets SET {', '.join(set_parts)} WHERE target_id = %s", vals)
        conn.commit()
    finally:
        conn.close()

    _log_operation(shop_id, 0, "target", target_id, f"更新成功: {updates}")
    return ({"status": "success", "message": "更新成功"})


def target_bid_recommendations(json_body):
    body = json_body or {}
    shop_id = body.get("shop_id")
    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400
    try:
        client = get_ads_api_client(int(shop_id))
        resp = client.get_target_bid_recommendations(body.get("payload", {}))
        return ({"status": "success", "data": resp})
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500


def create_targets(json_body):
    body = json_body or {}
    shop_id = body.get("shop_id")
    targets = body.get("targets", [])
    if not shop_id or not targets:
        return ({"status": "error", "message": "缺少 shop_id 或 targets"}), 400
    try:
        client = get_ads_api_client(int(shop_id))
        resp = client.create_targets(targets)
        campaign_id = targets[0].get("campaignId", 0) if targets else 0
        _log_operation(shop_id, campaign_id, "target", 0, f"批量创建 {len(targets)} 个投放")
        return ({"status": "success", "data": resp})
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500
