"""广告商品及投放状态。"""
from core.database import get_db_connection
from services.shops.clients import get_ads_api_client
from services.advertising import queries
from services.advertising.operations import _log_operation


def list_product_ads(query_args):
    return queries.listing('product', query_args)


def update_product_ad(json_body, ad_id):
    body = json_body or {}
    shop_id = body.get("shop_id")
    state = body.get("state")
    if not shop_id or not state:
        return ({"status": "error", "message": "缺少 shop_id 或 state"}), 400
    api_state = state.upper() if state else state
    if api_state == "ARCHIVED":
        api_state = "PAUSED"
    try:
        client = get_ads_api_client(int(shop_id))
        client.update_product_ad(ad_id, {"state": api_state})
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("UPDATE amazon_ads_product_ads SET state = %s WHERE ad_id = %s", (state, ad_id))
        conn.commit()
    finally:
        conn.close()

    _log_operation(shop_id, 0, "product_ad", ad_id, f"状态 -> {state}")
    return ({"status": "success", "message": "更新成功"})
