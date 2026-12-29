"""广告原始报告、导入缓存和重建任务持久化。"""
import hashlib
from core.database import get_db_connection
from services.advertising.reports import provenance


# API 列名 → DB 列名映射（基于 Amazon Ads API v3 实际返回的列名）
_COLUMN_MAP = [
    ("campaignId", "campaign_id"),
    ("campaignName", "campaign_name"),
    ("campaignStatus", "campaign_status"),
    ("campaignBudgetAmount", "campaign_budget"),
    ("campaignBudgetType", "campaign_budget_type"),
    ("adGroupId", "ad_group_id"),
    ("adGroupName", "ad_group_name"),
    ("advertisedAsin", "advertised_asin"),
    ("advertisedSku", "advertised_sku"),
    ("purchasedAsin", "purchased_asin"),
    ("keywordId", "keyword_id"),
    ("keyword", "keyword_text"),            # API 返回 keyword 不是 keywordText
    ("keywordType", "keyword_type"),
    ("matchType", "keyword_match_type"),     # API 返回 matchType 不是 keywordMatchType
    ("targeting", "targeting_expression"),   # API 返回 targeting 不是 targetingExpression
    ("searchTerm", "customer_search_term"),  # API 返回 searchTerm 不是 customerSearchTerm
    ("impressions", "impressions"),
    ("clicks", "clicks"),
    ("cost", "cost"),
    ("purchases7d", "purchases_7d"),
    ("purchases14d", "purchases_14d"),
    ("purchases30d", "purchases_30d"),
    ("sales7d", "sales_7d"),
    ("sales14d", "sales_14d"),
    ("sales30d", "sales_30d"),
    ("placementClassification", "placement"),
    ("topOfSearchImpressionShare", "top_of_search_impression_share"),
]


def _map_row(api_row):
    """将 Ads API 报告行映射为 DB 列字典"""
    db = {}
    for api_key, db_key in _COLUMN_MAP:
        db[db_key] = api_row.get(api_key, "")
    db["report_date"] = api_row.get("date", "")

    # 标准化 targeting_expression：报告用 close-match 等可读名 → API 枚举值
    _EXPR_NORMALIZE = {
        "close-match": "QUERY_HIGH_REL_MATCHES",
        "loose-match": "QUERY_BROAD_REL_MATCHES",
        "complements": "ASIN_ACCESSORY_RELATED",
        "substitutes": "ASIN_SUBSTITUTE_RELATED",
    }
    raw_expr = db.get("targeting_expression", "")
    if raw_expr in _EXPR_NORMALIZE:
        db["targeting_expression"] = _EXPR_NORMALIZE[raw_expr]

    return db


def _write_raw_reports(cursor, shop_id, report_type, rows, report_import_id=None, currency=None, provenance_enabled=None):
    """幂等写入 amazon_ads_raw_reports（哈希去重）"""
    inserted = 0
    updated = 0
    if not rows:
        return 0, 0
    if provenance_enabled is None:
        provenance_enabled = provenance.schema_ready(cursor)
    extra_column = ',report_import_id' if provenance_enabled else ''
    extra_value = ',%s' if provenance_enabled else ''
    extra_update = ',report_import_id=VALUES(report_import_id)' if provenance_enabled else ''
    currency_update = 'currency=VALUES(currency),' if currency else ''
    for row in rows:
        m = _map_row(row)
        # 计算行指纹: 所有唯一维度列拼接后 SHA-256
        hash_src = "|".join([
            str(shop_id),
            str(m.get("report_date", "")),
            str(report_type),
            str(m.get("campaign_id", "") or ""),
            str(m.get("ad_group_id", "") or ""),
            "",  # ad_id (暂无, 表中默认为空)
            str(m.get("advertised_asin", "") or ""),
            str(m.get("keyword_id", "") or ""),
            str(m.get("customer_search_term", "") or ""),
            str(m.get("targeting_expression", "") or ""),
            str(m.get("placement", "") or ""),
        ])
        row_hash = hashlib.sha256(hash_src.encode("utf-8")).hexdigest()

        cursor.execute(f"""
            INSERT INTO amazon_ads_raw_reports (
                shop_id, report_date, report_type,
                campaign_id, campaign_name, campaign_status, campaign_budget, campaign_budget_type,
                ad_group_id, ad_group_name, ad_group_status,
                advertised_asin, advertised_sku, purchased_asin,
                keyword_id, keyword_text, keyword_type, keyword_match_type,
                targeting_id, targeting_expression, targeting_type,
                customer_search_term,
                placement,
                impressions, clicks, cost,
                purchases_7d, purchases_14d, purchases_30d,
                sales_7d, sales_14d, sales_30d,
                top_of_search_impression_share,
                currency,row_hash{extra_column}
            ) VALUES (%s,%s,%s, %s,%s,%s,%s,%s, %s,%s,%s, %s,%s,%s, %s,%s,%s,%s, %s,%s,%s, %s, %s, %s,%s,%s, %s,%s,%s, %s,%s,%s, %s, %s,%s{extra_value})
            ON DUPLICATE KEY UPDATE
                campaign_name = VALUES(campaign_name),
                campaign_status = VALUES(campaign_status),
                campaign_budget = VALUES(campaign_budget),
                campaign_budget_type = VALUES(campaign_budget_type),
                ad_group_name = VALUES(ad_group_name),
                ad_group_status = VALUES(ad_group_status),
                advertised_sku = VALUES(advertised_sku),
                purchased_asin = VALUES(purchased_asin),
                keyword_text = VALUES(keyword_text),
                keyword_type = VALUES(keyword_type),
                keyword_match_type = VALUES(keyword_match_type),
                targeting_expression = VALUES(targeting_expression),
                targeting_type = VALUES(targeting_type),
                customer_search_term = VALUES(customer_search_term),
                placement = VALUES(placement),
                impressions = VALUES(impressions),
                clicks = VALUES(clicks),
                cost = VALUES(cost),
                purchases_7d = VALUES(purchases_7d),
                purchases_14d = VALUES(purchases_14d),
                purchases_30d = VALUES(purchases_30d),
                sales_7d = VALUES(sales_7d),
                sales_14d = VALUES(sales_14d),
                sales_30d = VALUES(sales_30d),
                top_of_search_impression_share = VALUES(top_of_search_impression_share),
                {currency_update} updated_at = NOW(){extra_update}
        """, (
            shop_id, m["report_date"], report_type,
            str(m.get("campaign_id","") or ""), str(m.get("campaign_name","") or ""),
            str(m.get("campaign_status","") or ""), _safe_decimal(m.get("campaign_budget")), str(m.get("campaign_budget_type","") or ""),
            str(m.get("ad_group_id","") or ""), str(m.get("ad_group_name","") or ""), str(m.get("ad_group_status","") or ""),
            str(m.get("advertised_asin","") or ""), str(m.get("advertised_sku","") or ""), str(m.get("purchased_asin","") or ""),
            str(m.get("keyword_id","") or ""), str(m.get("keyword_text","") or ""), str(m.get("keyword_type","") or ""), str(m.get("keyword_match_type","") or ""),
            str(m.get("targeting_id","") or ""), str(m.get("targeting_expression","") or ""), str(m.get("targeting_type","") or ""),
            str(m.get("customer_search_term","") or ""),
            str(m.get("placement","") or ""),
            int(m.get("impressions",0) or 0), int(m.get("clicks",0) or 0), float(m.get("cost",0) or 0),
            int(m.get("purchases_7d",0) or 0), int(m.get("purchases_14d",0) or 0), int(m.get("purchases_30d",0) or 0),
            float(m.get("sales_7d",0) or 0), float(m.get("sales_14d",0) or 0), float(m.get("sales_30d",0) or 0),
            _safe_decimal(m.get("top_of_search_impression_share")),
            currency or 'USD', row_hash,
            *([report_import_id] if provenance_enabled else []),
        ))
        if cursor.rowcount == 1: inserted += 1
        else: updated += 1
    return inserted, updated


def _safe_decimal(val):
    if val is None or val == "" or val == "None": return None
    try: return float(val)
    except (ValueError,TypeError): return None


def _aggregate_placement_rows(rows):
    """adGroup+campaignPlacement 报告按 (campaignId, placementClassification) 聚合指标

    因为 API 不返回 adGroupId 列（当 adGroup 和 campaignPlacement 同时作为 groupBy 时），
    多个 adGroup 会产生重复的 (campaign, placement) 行，需要在入库前聚合。
    """
    if not rows:
        return rows
    from collections import defaultdict
    metric_cols = ["impressions", "clicks", "cost",
                   "purchases7d", "purchases14d", "purchases30d",
                   "sales7d", "sales14d", "sales30d"]
    dim_cols = [c for c in rows[0].keys() if c not in metric_cols]

    groups = defaultdict(lambda: {"_metrics": {m: 0 for m in metric_cols}})
    for row in rows:
        key = (row.get("campaignId", ""), row.get("placementClassification", ""))
        g = groups[key]
        for m in metric_cols:
            val = row.get(m)
            if val is not None and val != "":
                g["_metrics"][m] += float(val) if m in ("cost", "sales7d", "sales14d", "sales30d") else int(val)
        # 保留第一行的维度数据
        if len(g) == 1:  # only _metrics key
            for dc in dim_cols:
                g[dc] = row.get(dc, "")

    aggregated = []
    for (cid, placement), g in groups.items():
        r = dict(g)
        m = r.pop("_metrics")
        r.update(m)
        r["campaignId"] = cid
        r["placementClassification"] = placement
        aggregated.append(r)
    return aggregated


def _report_cache_get(shop_id, report_type_key, report_date):
    """查询缓存的报告 ID"""
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute(
                "SELECT report_id, status FROM amazon_ads_report_cache "
                "WHERE shop_id=%s AND report_type=%s AND report_date=%s LIMIT 1",
                (shop_id, report_type_key, report_date))
            return c.fetchone()
    finally:
        conn.close()


def _report_cache_set(shop_id, report_type_key, report_date, report_id, status="PENDING"):
    """写入/更新报告 ID 缓存（新记录 insert_flag=0，UPDATE 时不动 insert_flag）"""
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute(
                "INSERT INTO amazon_ads_report_cache (shop_id, report_type, report_date, report_id, status, insert_flag) "
                "VALUES (%s,%s,%s,%s,%s, 0) "
                "ON DUPLICATE KEY UPDATE "
                "insert_flag=IF(report_id<>VALUES(report_id),0,insert_flag), "
                "created_at=IF(report_id<>VALUES(report_id),NOW(),created_at), "
                "report_id=VALUES(report_id), status=VALUES(status), updated_at=NOW()",
                (shop_id, report_type_key, report_date, report_id, status))
        conn.commit()
    finally:
        conn.close()


def _cache_set_insert_flag(shop_id, report_type, report_date, flag, report_id=None):
    """更新 insert_flag"""
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("UPDATE amazon_ads_report_cache SET insert_flag=%s, updated_at=NOW() "
                       "WHERE shop_id=%s AND report_type=%s AND report_date=%s" + (' AND report_id=%s' if report_id else ''),
                       (flag, shop_id, report_type, report_date, *([report_id] if report_id else [])))
        conn.commit()
    finally:
        conn.close()


def _cache_delete(shop_id, report_type, report_date):
    """删除缓存记录"""
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("DELETE FROM amazon_ads_report_cache WHERE shop_id=%s AND report_type=%s AND report_date=%s",
                       (shop_id, report_type, report_date))
        conn.commit()
    finally:
        conn.close()


def _cache_get_pending(shop_id, report_date, include_inserted=False):
    """获取指定日期待处理的缓存列表（insert_flag=0 且 status=PENDING）"""
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            extra = "" if include_inserted else " AND insert_flag = 0"
            c.execute(
                "SELECT report_type, report_id, insert_flag FROM amazon_ads_report_cache "
                "WHERE shop_id=%s AND report_date=%s AND status='PENDING'" + extra,
                (shop_id, report_date))
            return c.fetchall()
    finally:
        conn.close()


def _cache_get_expired(shop_id):
    """获取过期的 PENDING 缓存（>2h 未完成），用于 create 脚本重建"""
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute(
                "SELECT report_type, report_date FROM amazon_ads_report_cache "
                "WHERE shop_id=%s AND status='PENDING' AND insert_flag=0 "
                "AND created_at < NOW() - INTERVAL 2 HOUR",
                (shop_id,))
            return c.fetchall()
    finally:
        conn.close()


def _report_cache_clean(shop_id=None, keep_days=7):
    """清理过期的缓存报告 ID"""
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            if shop_id:
                c.execute(
                    "DELETE FROM amazon_ads_report_cache "
                    "WHERE shop_id=%s AND created_at < DATE_SUB(NOW(), INTERVAL %s DAY)",
                    (shop_id, keep_days))
            else:
                c.execute(
                    "DELETE FROM amazon_ads_report_cache "
                    "WHERE created_at < DATE_SUB(NOW(), INTERVAL %s DAY)",
                    (keep_days,))
            deleted = c.rowcount
        conn.commit()
        if deleted:
            print(f"[Ads Sync] 清理了 {deleted} 条过期缓存 (>{keep_days}天)")
        return deleted
    finally:
        conn.close()


def _write_report_result(shop_id, report_type_key, cfg, date_str, report_id, rows, force_refresh=False, evidence=None):
    """写入已下载报告数据到数据库，返回结果字典
    
    force_refresh=True 时先 DELETE 该日期该类型的旧数据，再插入（防止字段缺失/值变更导致 ON DUPLICATE 漏更新）
    """
    result = {"report_type": report_type_key, "rows": len(rows) if isinstance(rows, list) else 0, "inserted": 0, "updated": 0, "error": None}
    if not isinstance(rows, list) or any(not isinstance(r, dict) or r.get('date') != str(date_str) for r in rows):
        result['error'] = '报告内容含非预期日期或结构，未写入数据'
        return result
    if report_type_key == "spCampaignsPlacement":
        rows = _aggregate_placement_rows(rows)
    try:
        ins, upd = provenance.import_report(shop_id, report_type_key, date_str, report_id, rows,
            writer=_write_raw_reports, force_refresh=force_refresh, evidence=evidence, source_count=result['rows'])
        result['inserted'], result['updated'] = ins, upd
    except Exception as error:
        result['error'] = provenance.failure_hint(error)
        return result
    print(f"[Ads Sync] shop={shop_id} {report_type_key}: {len(rows)} rows ({result['inserted']} new)")
    return result


def _maybe_insert_rebuild_task(shop_id, date_str):
    """检查 date_str 的日报是否存在，存在则插入重建任务"""
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("SELECT 1 FROM report_advertising WHERE shop_id=%s AND report_date=%s LIMIT 1", (shop_id, date_str))
            if c.fetchone():
                c.execute("INSERT IGNORE INTO report_rebuild_tasks (report_date, task_type) VALUES (%s, 'advertising')", (date_str,))
        conn.commit()
    finally:
        conn.close()


def report_status(shop_id, date_str):
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("SELECT COUNT(1) AS cnt, SUM(cost) AS total FROM amazon_ads_raw_reports WHERE shop_id=%s AND report_date=%s", (shop_id, date_str))
            r = c.fetchone()
        return ({"status":"success","data":{"shop_id":shop_id,"date":date_str,"row_count":r['cnt'] or 0,"total_cost":float(r['total'] or 0),"has_data":(r['cnt'] or 0)>0}})
    finally:
        conn.close()
