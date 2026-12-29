"""广告实体同店写入，事务由同步或创建业务控制。"""
import json
from core.database import get_db_connection


def _safe_str(val, default=""):
    if val is None:
        return default
    return str(val)


def _safe_decimal(val):
    if val is None:
        return None
    return float(val)


def _safe_date(val):
    if val is None or val == "":
        return None
    return str(val)[:10]


def _safe_json(val):
    if val is None:
        return None
    return json.dumps(val, ensure_ascii=False)


def save_campaigns(cursor, campaigns, shop_id, profile_id):
    for item in campaigns:
        bid = item.get("dynamicBidding") or item.get("bidding")
        # v3 API: budget 是嵌套对象 { budget, budgetType }
        budget_obj = item.get("budget", {}) or {}
        daily_budget = budget_obj.get("budget") if isinstance(budget_obj, dict) else None
        # v3 list 不返回 servingStatus，使用 state 作为回退
        serving_status = item.get("servingStatus") or ""
        cursor.execute("""
            INSERT INTO amazon_ads_campaigns
                (shop_id, profile_id, campaign_id, name, campaign_type, targeting_type,
                 state, serving_status, daily_budget, start_date, end_date,
                 bidding, portfolio_id, last_update_datetime, synced_at)
            VALUES (%s,%s,%s,%s,%s,%s, %s,%s,%s,%s,%s, %s,%s,%s, NOW())
            ON DUPLICATE KEY UPDATE
                name=VALUES(name), campaign_type=VALUES(campaign_type),
                targeting_type=VALUES(targeting_type), state=VALUES(state),
                serving_status=VALUES(serving_status), daily_budget=VALUES(daily_budget),
                start_date=VALUES(start_date), end_date=VALUES(end_date),
                bidding=VALUES(bidding), portfolio_id=VALUES(portfolio_id),
                last_update_datetime=VALUES(last_update_datetime), synced_at=NOW()
        """, (
            shop_id, profile_id,
            int(item["campaignId"]), _safe_str(item.get("name")),
            _safe_str(item.get("campaignType", "sponsoredProducts")),
            _safe_str(item.get("targetingType")),
            _safe_str(item.get("state")), _safe_str(serving_status),
            _safe_decimal(daily_budget),
            _safe_date(item.get("startDate")), _safe_date(item.get("endDate")),
            _safe_json(bid),
            int(item["portfolioId"]) if item.get("portfolioId") else None,
            _safe_date(item.get("lastUpdateDateTime")),
        ))
    return len(campaigns)


def save_ad_groups(cursor, ad_groups):
    for item in ad_groups:
        cursor.execute("""
            INSERT INTO amazon_ads_ad_groups
                (campaign_id, ad_group_id, name, state, default_bid,
                 serving_status, last_update_datetime, synced_at)
            VALUES (%s,%s,%s,%s,%s, %s,%s, NOW())
            ON DUPLICATE KEY UPDATE
                campaign_id=VALUES(campaign_id), name=VALUES(name),
                state=VALUES(state), default_bid=VALUES(default_bid),
                serving_status=VALUES(serving_status),
                last_update_datetime=VALUES(last_update_datetime), synced_at=NOW()
        """, (
            int(item["campaignId"]),
            int(item["adGroupId"]), _safe_str(item.get("name")),
            _safe_str(item.get("state")), _safe_decimal(item.get("defaultBid")),
            _safe_str(item.get("servingStatus")),
            _safe_date(item.get("lastUpdateDateTime")),
        ))
    return len(ad_groups)


def save_product_ads(cursor, product_ads):
    for item in product_ads:
        cursor.execute("""
            INSERT INTO amazon_ads_product_ads
                (campaign_id, ad_group_id, ad_id, asin, sku,
                 state, serving_status, last_update_datetime, synced_at)
            VALUES (%s,%s,%s,%s,%s, %s,%s,%s, NOW())
            ON DUPLICATE KEY UPDATE
                campaign_id=VALUES(campaign_id), ad_group_id=VALUES(ad_group_id),
                asin=VALUES(asin), sku=VALUES(sku),
                state=VALUES(state), serving_status=VALUES(serving_status),
                last_update_datetime=VALUES(last_update_datetime), synced_at=NOW()
        """, (
            int(item["campaignId"]) if item.get("campaignId") else 0,
            int(item["adGroupId"]) if item.get("adGroupId") else 0,
            int(item["adId"]),
            _safe_str(item.get("asin")), _safe_str(item.get("sku")),
            _safe_str(item.get("state")), _safe_str(item.get("servingStatus")),
            _safe_date(item.get("lastUpdateDateTime")),
        ))
    return len(product_ads)


def save_keywords(cursor, keywords):
    for item in keywords:
        cursor.execute("""
            INSERT INTO amazon_ads_keywords
                (campaign_id, ad_group_id, keyword_id, keyword_text, match_type,
                 state, bid, serving_status, last_update_datetime, synced_at)
            VALUES (%s,%s,%s,%s,%s, %s,%s,%s,%s, NOW())
            ON DUPLICATE KEY UPDATE
                campaign_id=VALUES(campaign_id), ad_group_id=VALUES(ad_group_id),
                keyword_text=VALUES(keyword_text), match_type=VALUES(match_type),
                state=VALUES(state), bid=VALUES(bid),
                serving_status=VALUES(serving_status),
                last_update_datetime=VALUES(last_update_datetime), synced_at=NOW()
        """, (
            int(item["campaignId"]),
            int(item["adGroupId"]),
            int(item["keywordId"]),
            _safe_str(item.get("keywordText")),
            _safe_str(item.get("matchType")),
            _safe_str(item.get("state")),
            _safe_decimal(item.get("bid")),
            _safe_str(item.get("servingStatus")),
            _safe_date(item.get("lastUpdateDateTime")),
        ))
    return len(keywords)


def _sync_created_keywords(resp, shop_id, original_keywords):
    """将批量创建的关键词响应写入本地 DB"""
    if not resp or not original_keywords:
        return

    # 当前接口实际返回格式：
    # {"keywords": {"error": [], "success": [{"index": 0, "keywordId": "..."}]}}
    success_items = []
    if isinstance(resp, dict):
        keywords = resp.get("keywords")
        if isinstance(keywords, dict):
            success_items = keywords.get("success") or []
    if not success_items:
        return

    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            for item in success_items:
                if not isinstance(item, dict):
                    continue
                idx = item.get("index")
                keyword_id = item.get("keywordId")
                if idx is None or keyword_id is None or idx < 0 or idx >= len(original_keywords):
                    continue

                req = original_keywords[idx]
                c.execute("""
                    INSERT INTO amazon_ads_keywords
                        (campaign_id, ad_group_id, keyword_id, keyword_text,
                         match_type, state, bid, serving_status,
                         last_update_datetime, synced_at)
                    VALUES (%s,%s,%s,%s, %s,%s,%s,%s, %s, NOW())
                    ON DUPLICATE KEY UPDATE
                        keyword_text=VALUES(keyword_text),
                        match_type=VALUES(match_type),
                        state=VALUES(state), bid=VALUES(bid),
                        serving_status=VALUES(serving_status),
                        last_update_datetime=VALUES(last_update_datetime),
                        synced_at=NOW()
                """, (
                    int(req.get("campaignId", 0) or 0),
                    int(req.get("adGroupId", 0) or 0),
                    int(keyword_id),
                    _safe_str(req.get("keywordText")),
                    _safe_str(req.get("matchType")),
                    _safe_str(req.get("state", "enabled")),
                    _safe_decimal(req.get("bid")),
                    "",  # 创建接口不返回 servingStatus
                    None,
                ))
        conn.commit()
    finally:
        conn.close()


def save_targets(cursor, targets):
    for item in targets:
        expr = item.get("expression") or item.get("expressions") or []
        resolved = item.get("resolvedExpression") or item.get(
            "resolvedExpressionsTextDelimited", "")
        if isinstance(resolved, (list, tuple)):
            parts = []
            for x in resolved:
                if isinstance(x, dict):
                    parts.append(x.get("type") or x.get("name") or json.dumps(x))
                else:
                    parts.append(str(x))
            resolved = ", ".join(parts)
        elif isinstance(resolved, dict):
            resolved = resolved.get("type") or resolved.get("name") or json.dumps(resolved)
        cursor.execute("""
            INSERT INTO amazon_ads_targets
                (campaign_id, ad_group_id, target_id, expression,
                 resolved_expression, state, bid,
                 serving_status, last_update_datetime, synced_at)
            VALUES (%s,%s,%s,%s, %s,%s,%s, %s,%s, NOW())
            ON DUPLICATE KEY UPDATE
                campaign_id=VALUES(campaign_id), ad_group_id=VALUES(ad_group_id),
                expression=VALUES(expression),
                resolved_expression=VALUES(resolved_expression),
                state=VALUES(state), bid=VALUES(bid),
                serving_status=VALUES(serving_status),
                last_update_datetime=VALUES(last_update_datetime), synced_at=NOW()
        """, (
            int(item["campaignId"]),
            int(item["adGroupId"]),
            int(item["targetId"]),
            _safe_json(expr),
            _safe_str(resolved),
            _safe_str(item.get("state")),
            _safe_decimal(item.get("bid")),
            _safe_str(item.get("servingStatus")),
            _safe_date(item.get("lastUpdateDateTime")),
        ))
    return len(targets)
