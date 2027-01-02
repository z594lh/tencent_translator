"""广告列表指标及筛选条件。"""
import json
from datetime import datetime, timedelta


SERVING_STATUS_MAP = {
    "CAMPAIGN_STATUS_ENABLED": "投放中",
    "CAMPAIGN_OUT_OF_BUDGET": "超预算",
    "CAMPAIGN_PAUSED": "已暂停",
    "CAMPAIGN_ARCHIVED": "已归档",
    "PENDING_REVIEW": "待审核",
    "REJECTED": "已拒绝",
    "PENDING_START_DATE": "待开始",
    "ENDED": "已结束",
    "CAMPAIGN_INCOMPLETE": "未完成",
    "AD_STATUS_LIVE": "投放中",
    "TARGETING_CLAUSE_STATUS_LIVE": "投放中",
}


BIDDING_STRATEGY_MAP = {
    "LEGACY_FOR_SALES": "动态竞价-仅降低",
    "AUTO_FOR_SALES": "动态竞价-提高和降低",
    "MANUAL": "固定竞价",
}


MATCH_TYPE_MAP = {
    "EXACT": "精准匹配",
    "BROAD": "广泛匹配",
    "PHRASE": "词组匹配",
    "NEGATIVE_EXACT": "否定精准",
    "NEGATIVE_PHRASE": "否定词组",
    "NEGATIVE_BROAD": "否定广泛",
}


def _get_shop_id_optional(query_args):
    v = query_args.get("shop_id", "").strip()
    if v:
        try:
            return int(v)
        except (ValueError, TypeError):
            return None
    return None


def _parse_pagination(query_args):
    try:
        page = int(query_args.get("page", 1))
    except (ValueError, TypeError):
        page = 1
    try:
        page_size = int(query_args.get("page_size", 20))
        page_size = max(1, min(page_size, 100))
    except (ValueError, TypeError):
        page_size = 20
    return max(1, page), page_size


def _parse_date_range(query_args):
    start = query_args.get("start_date", "").strip()
    end = query_args.get("end_date", "").strip()
    if not start:
        start = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d")
    if not end:
        end = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
    return start, end


def _compute_metrics(d):
    impressions = int(d.get("impressions") or 0)
    clicks = int(d.get("clicks") or 0)
    cost = float(d.get("cost") or 0)
    sales = float(d.get("sales_7d") or d.get("sales") or 0)
    orders = int(d.get("purchases_7d") or d.get("orders") or 0)

    d["cpc"] = round(cost / clicks, 4) if clicks > 0 else None
    d["ctr"] = round(clicks / impressions * 100, 4) if impressions > 0 else None
    d["cvr"] = round(orders / clicks * 100, 4) if clicks > 0 else None
    d["cpa"] = round(cost / orders, 4) if orders > 0 else None
    d["roas"] = round(sales / cost, 4) if cost > 0 else None
    d["acos"] = round(cost / sales * 100, 4) if sales > 0 else None
    return d


def _map_entity_row(row, entity_type="campaign"):
    d = dict(row) if row else {}
    ss = (d.get("serving_status") or "").strip()
    if ss:
        d["serving_status_label"] = SERVING_STATUS_MAP.get(ss, ss)
    bidding = d.get("bidding")
    if bidding:
        if isinstance(bidding, str):
            try:
                bidding = json.loads(bidding)
            except (json.JSONDecodeError, TypeError):
                bidding = None
        if isinstance(bidding, dict):
            strategy = bidding.get("strategy", "")
            d["bidding_strategy"] = strategy
            d["bidding_strategy_label"] = BIDDING_STRATEGY_MAP.get(strategy, strategy)
    mt = (d.get("match_type") or "").strip()
    if mt:
        d["match_type_label"] = MATCH_TYPE_MAP.get(mt, mt)
    # auto 定向 bid 为 null 时用广告组 default_bid 兜底
    if d.get("bid") is None:
        ag_bid = d.get("ad_group_default_bid")
        if ag_bid is not None:
            d["bid"] = ag_bid
    _compute_metrics(d)
    return d
