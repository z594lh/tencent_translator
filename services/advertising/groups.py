"""广告组查询与竞价设置。"""
from core.database import get_db_connection
from services.shops.clients import get_ads_api_client
from services.advertising import queries
from services.advertising.operations import _log_operation


def list_ad_groups(query_args):
    return queries.listing('group', query_args)


def ad_group_detail(ad_group_id, args):
    return queries.detail(args, ad_group_id=ad_group_id)


def update_ad_group(json_body, ad_group_id):
    body = json_body or {}
    shop_id = body.get("shop_id")
    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400

    try:
        client = get_ads_api_client(int(shop_id))
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 400

    updates = {}
    for key in ("state", "defaultBid"):
        if key in body:
            v = body[key]
            if key == "defaultBid":
                try:
                    v = float(v)
                except (ValueError, TypeError):
                    return ({"status": "error", "message": "defaultBid 必须是数字"}), 400
            updates[key] = v
    if not updates:
        return ({"status": "error", "message": "无更新字段"}), 400

    api_updates = dict(updates)
    db_state = updates.get("state")
    if db_state and str(db_state).lower() == "archived":
        api_updates["state"] = "PAUSED"

    try:
        client.update_ad_group(ad_group_id, api_updates)
    except Exception as e:
        _log_operation(shop_id, 0, "ad_group", ad_group_id,
                       f"更新失败: {updates}", status=0, error_message=str(e))
        return ({"status": "error", "message": str(e)}), 500

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            set_parts, vals = [], []
            if "state" in updates:
                set_parts.append("state = %s"); vals.append(updates["state"])
            if "defaultBid" in updates:
                set_parts.append("default_bid = %s"); vals.append(float(updates["defaultBid"]))
            if set_parts:
                vals.append(ad_group_id)
                c.execute(f"UPDATE amazon_ads_ad_groups SET {', '.join(set_parts)} WHERE ad_group_id = %s", vals)
        conn.commit()
    finally:
        conn.close()

    _log_operation(shop_id, 0, "ad_group", ad_group_id, f"更新成功: {updates}")
    return ({"status": "success", "message": "更新成功"})
