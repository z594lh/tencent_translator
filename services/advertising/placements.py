"""广告位报表和竞价调整。"""
from services.permissions.shop_scope import current as shop_scope
import json
from core.database import get_db_connection
from services.shops.clients import get_ads_api_client
from services.advertising.metrics import _get_shop_id_optional, _parse_date_range, _compute_metrics
from services.advertising.operations import _log_operation
from services.advertising.queries import REPORT_SCOPE


_PLACEMENT_MAP = {
    "PLACEMENT_TOP_OF_SEARCH": "Top of Search on-Amazon",
    "PLACEMENT_TOP": "Top of Search on-Amazon",
    "PLACEMENT_REST_OF_SEARCH": "Other on-Amazon",
    "PLACEMENT_PRODUCT_PAGE": "Detail Page on-Amazon",
}


# 前端可能传错的 placement → Amazon API 正确值
_PLACEMENT_FIX = {
    "PLACEMENT_TOP_OF_SEARCH": "PLACEMENT_TOP",
    "PLACEMENT_PRODUCT_DETAIL": "PLACEMENT_PRODUCT_PAGE",
}


def list_placements(query_args):
    """广告位报表 + 当前出价调整百分比"""
    campaign_id = query_args.get("campaign_id", "").strip()
    if not campaign_id:
        return ({"status": "error", "message": "缺少 campaign_id"}), 400

    start_date, end_date = _parse_date_range(query_args)
    shop_id = _get_shop_id_optional(query_args)

    # 查当前竞价调整百分比
    placement_fee = {}
    c0 = get_db_connection()
    try:
        with c0.cursor() as c:
            c.execute("SELECT a.bidding FROM amazon_ads_campaigns a JOIN amazon_shops s "
                      "ON a.shop_id=s.id AND s.status=1 AND s.ads_profile_id=a.profile_id "
                      "WHERE a.campaign_id=%s AND a.shop_id=%s AND " + shop_scope().condition("a.shop_id"),
                      (campaign_id, shop_id))
            row = c.fetchone()
        if not row:
            return {"status":"error","message":"所选店铺下找不到该广告活动"}, 404
        if row.get("bidding"):
            b = row["bidding"]
            if isinstance(b, str):
                try: b = json.loads(b)
                except: pass
            for pb in b.get("placementBidding", []) if isinstance(b, dict) else []:
                nm = _PLACEMENT_MAP.get(pb.get("placement", ""))
                if nm:
                    placement_fee[nm] = pb.get("percentage", 0)
    finally:
        c0.close()

    conn = get_db_connection()
    try:
        where = ["report_type = 'spCampaignsPlacement'", "campaign_id = %s",
                 "report_date BETWEEN %s AND %s"]
        params = [campaign_id, start_date, end_date]
        where.extend([shop_scope().condition('shop_id'), REPORT_SCOPE])
        if shop_id:
            where.append("shop_id = %s"); params.append(shop_id)

        where_sql = "WHERE " + " AND ".join(where)
        with conn.cursor() as c:
            c.execute(f"""
                SELECT placement, COALESCE(SUM(impressions),0) impressions,
                COALESCE(SUM(clicks),0) clicks, COALESCE(SUM(cost),0) cost,
                COALESCE(SUM(purchases_7d),0) purchases_7d,
                COALESCE(SUM(purchases_14d),0) purchases_14d,
                COALESCE(SUM(purchases_30d),0) purchases_30d,
                COALESCE(SUM(sales_7d),0) sales_7d,
                COALESCE(SUM(sales_14d),0) sales_14d,
                COALESCE(SUM(sales_30d),0) sales_30d,
                COALESCE(MAX(top_of_search_impression_share),0) top_of_search_impression_share
                FROM amazon_ads_raw_reports r
                {where_sql} GROUP BY placement ORDER BY cost DESC
            """, params)
            rows = list(c.fetchall())

        existing = {r["placement"] for r in rows}
        for rn in ("Top of Search on-Amazon", "Other on-Amazon", "Detail Page on-Amazon"):
            if rn not in existing:
                rows.append({"placement": rn, "impressions":0,"clicks":0,"cost":0,
                    "purchases_7d":0,"purchases_14d":0,"purchases_30d":0,
                    "sales_7d":0,"sales_14d":0,"sales_30d":0})

        list_data = []
        for r in rows:
            d = dict(r)
            d["percentage"] = placement_fee.get(d["placement"], 0)
            _compute_metrics(d)
            list_data.append(d)

        return ({"status": "success", "data": {"list": list_data}})
    finally:
        conn.close()


def update_placement_bid(json_body, campaign_id):
    body = json_body or {}
    shop_id = body.get("shop_id")
    if not shop_id:
        return ({"status": "error", "message": "缺少 shop_id"}), 400

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("SELECT bidding FROM amazon_ads_campaigns WHERE campaign_id = %s AND " + shop_scope().condition("shop_id"), (campaign_id,))
            row = c.fetchone()
    finally:
        conn.close()

    if not row or not row.get("bidding"):
        return ({"status": "error", "message": "活动无 bidding 配置"}), 400

    bidding = row["bidding"]
    if isinstance(bidding, str):
        try:
            bidding = json.loads(bidding)
        except json.JSONDecodeError:
            bidding = {}

    placement_bidding = bidding.get("placementBidding", [])
    placement_name = body.get("placement")
    # 纠正前端可能的错误 placement 值
    if placement_name in _PLACEMENT_FIX:
        placement_name = _PLACEMENT_FIX[placement_name]
    percentage = body.get("percentage")
    if not placement_name or percentage is None:
        return ({"status": "error", "message": "缺少 placement 或 percentage"}), 400

    updated = False
    for pb in placement_bidding:
        if pb.get("placement") == placement_name:
            pb["percentage"] = int(percentage)
            updated = True
            break
    if not updated:
        placement_bidding.append({"placement": placement_name, "percentage": int(percentage)})
    bidding["placementBidding"] = placement_bidding

    try:
        client = get_ads_api_client(int(shop_id))
        client.update_campaign(campaign_id, {"bidding": bidding})
    except Exception as e:
        _log_operation(shop_id, campaign_id, "placement", campaign_id,
                       "更新出价失败", status=0, error_message=str(e))
        return ({"status": "error", "message": str(e)}), 500

    conn2 = get_db_connection()
    try:
        with conn2.cursor() as c:
            c.execute("UPDATE amazon_ads_campaigns SET bidding = %s WHERE campaign_id = %s",
                      (json.dumps(bidding), campaign_id))
        conn2.commit()
    finally:
        conn2.close()

    _log_operation(shop_id, campaign_id, "placement", campaign_id,
                   f"更新广告位出价: {placement_name} -> {percentage}%")
    return ({"status": "success", "message": "更新成功"})
