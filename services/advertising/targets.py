"""商品定向与自动投放。"""
from services.permissions.shop_scope import current as shop_scope
from core.database import get_db_connection
from services.advertising import display as ads_display
from services.shops.clients import get_ads_api_client
from services.advertising.metrics import _get_shop_id_optional, _parse_date_range, _map_entity_row
from services.advertising.operations import _log_operation


def _query_entity_with_report(query_args, entity_table, entity_join_col, entity_fields,
                              report_type, report_join_col, metrics,
                              where_extra="", where_params=None,
                              order_by="cost DESC", page=None, page_size=None,
                              join_extra="", extra_left_join=""):
    """通用查询：实体表 JOIN 报表表，按日期范围聚合指标
    
    join_extra: 额外的 JOIN ON 条件，如 "AND r.campaign_id = e.campaign_id AND r.ad_group_id = e.ad_group_id"
    extra_left_join: 额外的 LEFT JOIN 子句，如 "LEFT JOIN amazon_ads_ad_groups ag ON ag.ad_group_id = e.ad_group_id"
    """
    start_date, end_date = _parse_date_range(query_args)
    shop_id = _get_shop_id_optional(query_args)
    campaign_id = query_args.get("campaign_id", "").strip() or None
    ad_group_id = query_args.get("ad_group_id", "").strip() or None

    # ON 子句条件（报表相关）
    on_clauses = [f"r.report_type = %s",
                  f"r.report_date BETWEEN %s AND %s"]
    params = [report_type, start_date, end_date]
    join_where = join_extra

    if shop_id:
        on_clauses.append("r.shop_id = %s")
        params.append(shop_id)
        if entity_table == "amazon_ads_campaigns":
            join_where = (join_where + " " if join_where else "") + "AND e.shop_id = r.shop_id"

    # WHERE 子句条件（实体相关）
    on_clauses.append(shop_scope().condition("r.shop_id"))
    where_clauses = ["e.campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns WHERE " + shop_scope().condition("shop_id") + ")"]
    if shop_id:
        where_clauses.append("e.campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns WHERE shop_id=%s)")
        params.append(shop_id)

    if campaign_id:
        where_clauses.append("e.campaign_id = %s")
        params.append(campaign_id)
    if ad_group_id:
        where_clauses.append("e.ad_group_id = %s")
        params.append(ad_group_id)

    if where_extra:
        where_clauses.append(where_extra)

    search = query_args.get("search", "").strip()
    state = query_args.get("state", "").strip()
    serving_status = query_args.get("serving_status", "").strip()

    if search:
        where_clauses.append(f"(e.name LIKE %s OR CAST(e.{entity_join_col} AS CHAR) = %s)")
        params.extend([f"%{search}%", search])
    if state:
        if state == "unarchived":
            where_clauses.append("e.state != %s")
            params.append("archived")
        else:
            where_clauses.append("e.state = %s")
            params.append(state)
    if serving_status:
        where_clauses.append("e.serving_status = %s")
        params.append(serving_status)

    if where_params:
        where_clauses.extend(where_params[0])
        params.extend(where_params[1])

    on_sql = " AND ".join(on_clauses)
    where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""

    allowed_sort = {"cost", "impressions", "clicks", "cpc", "ctr", "cvr", "cpa", "acos",
                    "sales_7d", "purchases_7d", "name", "state", "serving_status"}
    sort_by = query_args.get("sort_by", "").strip()
    sort_dir = query_args.get("sort_dir", "desc").strip()
    if sort_by not in allowed_sort:
        sort_by = "cost"
    sort_dir = "DESC" if sort_dir.lower() == "desc" else "ASC"

    safe_fields = []
    for f in entity_fields.strip().split(","):
        f = f.strip()
        if not f:
            continue
        # 提取别名: "e.name AS name" → alias="name", expr="e.name"
        parts = f.split()
        if len(parts) >= 3 and parts[-2].upper() == "AS":
            alias = parts[-1]
            expr = " ".join(parts[:-2])
        else:
            alias = parts[-1].split(".")[-1]  # e.name → name
            expr = f
        if alias == entity_join_col or f.endswith(f".{entity_join_col}"):
            safe_fields.append(f)
        else:
            safe_fields.append(f"MIN({expr}) AS {alias}")

    sql = f"""
        SELECT {', '.join(safe_fields)},
               COALESCE(SUM(r.impressions), 0) AS impressions,
               COALESCE(SUM(r.clicks), 0) AS clicks,
               COALESCE(SUM(r.cost), 0) AS cost,
               COALESCE(SUM(r.purchases_7d), 0) AS purchases_7d,
               COALESCE(SUM(r.purchases_14d), 0) AS purchases_14d,
               COALESCE(SUM(r.purchases_30d), 0) AS purchases_30d,
               COALESCE(SUM(r.sales_7d), 0) AS sales_7d,
               COALESCE(SUM(r.sales_14d), 0) AS sales_14d,
               COALESCE(SUM(r.sales_30d), 0) AS sales_30d,
               COALESCE(MAX(r.top_of_search_impression_share), 0) AS top_of_search_impression_share
         FROM {entity_table} e
         LEFT JOIN amazon_ads_raw_reports r ON {report_join_col} = e.{entity_join_col} {join_where} AND {on_sql}
         {extra_left_join}
         {where_sql}
         GROUP BY e.{entity_join_col}
         ORDER BY {sort_by} {sort_dir}
     """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            if page is not None and page_size is not None:
                count_sql = f"""
                    SELECT COUNT(DISTINCT e.{entity_join_col}) AS total
                    FROM {entity_table} e
                    LEFT JOIN amazon_ads_raw_reports r ON {report_join_col} = e.{entity_join_col} {join_where} AND {on_sql}
                    {extra_left_join}
                    {where_sql}
                """
                cursor.execute(count_sql, params)
                total = cursor.fetchone()["total"]
                sql += " LIMIT %s OFFSET %s"
                cursor.execute(sql, params + [page_size, (page - 1) * page_size])
            else:
                cursor.execute(sql, params)
                total = None
            rows = cursor.fetchall()
            return [dict(r) for r in rows], total
    finally:
        conn.close()


def list_targets(query_args, only_auto=False):
    entity_fields = """
        e.target_id, e.resolved_expression, e.state, e.bid,
        e.serving_status, e.campaign_id, e.ad_group_id,
        ag.default_bid AS ad_group_default_bid
    """
    # 报告用 close-match/loose-match/complements/substitutes，实体用 API 枚举值，需 CASE-WHEN 映射
    targeting_expr_map = (
        "CASE r.targeting_expression "
        "WHEN 'close-match' THEN 'QUERY_HIGH_REL_MATCHES' "
        "WHEN 'loose-match' THEN 'QUERY_BROAD_REL_MATCHES' "
        "WHEN 'complements' THEN 'ASIN_ACCESSORY_RELATED' "
        "WHEN 'substitutes' THEN 'ASIN_SUBSTITUTE_RELATED' "
        "ELSE r.targeting_expression END"
    )
    where_extra = ""
    if only_auto:
        where_extra = (
            "e.campaign_id IN (SELECT campaign_id FROM amazon_ads_campaigns "
            "WHERE targeting_type = 'AUTO')"
        )
    try:
        rows, total = _query_entity_with_report(query_args, 
            entity_table="amazon_ads_targets",
            entity_join_col="resolved_expression",
            entity_fields=entity_fields,
            report_type="spTargeting",
            report_join_col=targeting_expr_map,
            metrics="",
            join_extra="AND r.campaign_id = e.campaign_id AND r.ad_group_id = e.ad_group_id",
            extra_left_join="LEFT JOIN amazon_ads_ad_groups ag ON ag.ad_group_id = e.ad_group_id",
            where_extra=where_extra,
        )
    except Exception as e:
        return ({"status": "error", "message": str(e)}), 500

    list_data = [_map_entity_row(r) for r in rows]
    for item in list_data:
        item['resolved_expression_label'] = ads_display.auto_label(item.get('resolved_expression')) or item.get('resolved_expression')
        item['state_label'] = ads_display.STATES.get(str(item.get('state') or '').upper(), item.get('state'))
    return ({
        "status": "success",
        "data": {"list": list_data, "total": total or len(list_data)},
    })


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
