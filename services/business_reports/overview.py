"""经营日报明细、成本及趋势。"""
from services.permissions.shop_scope import current as shop_scope
from core.database import get_db_connection
from services.business_reports import calendar, checks, changes
from services.amazon_finance.accounts import accounts
from services.business_reports.daily import generate_business_daily
from services.business_reports.filters import _to_json_serializable, _parse_pagination, _get_shop_id_optional


def business_calendar(query_args):
    db = get_db_connection()
    try:
        with db.cursor() as cur:
            return dict(status='success',data=calendar.overview(cur,query_args.get('shop_id',type=int)))
    finally:
        db.close()


def business_pending(query_args):
    db = get_db_connection()
    try:
        with db.cursor() as cur:
            a = changes.current(cur,query_args.get('shop_id',type=int))
            if not a:
                raise ValueError()
            rows = checks.details(cur,a,query_args.get('date'))
            return dict(status='success',data=_to_json_serializable(rows))
    except ValueError:
        return dict(status='error',message='店铺或日期无效'),400
    finally:
        db.close()


def list_business_reports(query_args):
    """
    分页查询经营报表列表
    周报/月报实时从日报数据聚合，不再预生成。
    """
    try:
        report_type = query_args.get('type', '').strip() or 'daily'
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)
        page, page_size = _parse_pagination(query_args)

        conn = get_db_connection()
        try:
            if report_type in ('weekly', 'monthly'):
                # 实时聚合
                if report_type == 'weekly':
                    group_expr = "YEARWEEK(report_date, 1)"
                    label_expr = "CONCAT(MIN(report_date), '~', MAX(report_date)) AS report_week"
                    order_by = "ORDER BY MIN(report_date) DESC"
                else:
                    group_expr = "DATE_FORMAT(report_date, '%%Y-%%m')"
                    label_expr = "DATE_FORMAT(MIN(report_date), '%%Y-%%m') AS report_month"
                    order_by = "ORDER BY MIN(report_date) DESC"

                where_clauses = ["report_type = 'daily'"]
                params = []
                where_clauses.append(shop_scope().condition('shop_id'))
                if shop_id is not None:
                    where_clauses.append("shop_id = %s"); params.append(shop_id)
                if start_date:
                    where_clauses.append("report_date >= %s"); params.append(start_date)
                if end_date:
                    where_clauses.append("report_date <= %s"); params.append(end_date)
                where_sql = "WHERE " + " AND ".join(where_clauses)

                with conn.cursor() as cursor:
                    cursor.execute(f"""
                        SELECT COUNT(DISTINCT {group_expr}) AS total
                        FROM report_business
                        {where_sql}
                    """, params)
                    total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                with conn.cursor() as cursor:
                    cursor.execute(f"""
                        SELECT
                            {label_expr},
                            SUM(order_count) AS order_count,
                            SUM(total_sales) AS total_sales,
                            SUM(gross_profit) AS gross_profit,
                            SUM(product_cost) AS product_cost,
                            SUM(fba_fees) AS fba_fees,
                            SUM(platform_fees) AS platform_fees,
                            SUM(headway_cost) AS headway_cost,
                            SUM(ad_cost) AS ad_cost,
                            SUM(refund_amount) AS refund_amount,
                            SUM(total_cost) AS total_cost,
                            {group_expr} AS period_key,
                            CASE WHEN SUM(total_sales) > 0 THEN SUM(gross_profit) / SUM(total_sales) * 100 ELSE 0 END AS profit_margin
                        FROM report_business
                        {where_sql}
                        GROUP BY {group_expr}
                        {order_by}
                        LIMIT %s OFFSET %s
                    """, params + [page_size, offset])
                    rows = cursor.fetchall()
                    # 日报金额不与明细联表。动销只在本页已生成的店铺日报范围内去重。
                    if rows:
                        cursor.execute(f"""
                            SELECT b.period_key, COUNT(DISTINCT b.shop_id,BINARY p.sku) AS n
                            FROM (SELECT shop_id,report_date,{group_expr} AS period_key
                                  FROM report_business {where_sql} AND {group_expr} IN %s) b
                            JOIN sku_profit p ON p.shop_id=b.shop_id AND p.report_date=b.report_date
                            WHERE p.sales_qty>0 GROUP BY b.period_key
                        """, params + [tuple(row['period_key'] for row in rows)])
                        counts = {r['period_key']:r['n'] for r in cursor.fetchall()}
                        for row in rows:
                            row['sku_count'] = counts.get(row.pop('period_key'), 0)

                return ({
                    "status": "success",
                    "data": {
                        "list": _to_json_serializable(rows),
                        "total": total,
                        "page": page,
                        "page_size": page_size,
                    }
                })
            else:
                # daily: 直接查表
                where_clauses = []
                params = []
                if report_type:
                    where_clauses.append("report_type = %s"); params.append(report_type)
                where_clauses.append(shop_scope().condition('shop_id'))
                if shop_id is not None:
                    where_clauses.append("shop_id = %s"); params.append(shop_id)
                if start_date:
                    where_clauses.append("report_date >= %s"); params.append(start_date)
                if end_date:
                    where_clauses.append("report_date <= %s"); params.append(end_date)
                where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

                with conn.cursor() as cursor:
                    cursor.execute(f"SELECT COUNT(*) AS total FROM report_business {where_sql}", params)
                    total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                with conn.cursor() as cursor:
                    cursor.execute(f"""
                        SELECT * FROM report_business
                        {where_sql}
                        ORDER BY report_date DESC, id DESC
                        LIMIT %s OFFSET %s
                    """, params + [page_size, offset])
                    rows = cursor.fetchall()
                    checks.attach(cursor,rows,[a for _,_,a in accounts(cursor)])

                return ({
                    "status": "success",
                    "data": {
                        "list": _to_json_serializable(rows),
                        "total": total,
                        "page": page,
                        "page_size": page_size,
                    }
                })
        finally:
            conn.close()
    except Exception as e:
        print(f"[list_business_reports] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def business_summary(query_args):
    try:
        report_type = query_args.get('type', '').strip() or 'daily'
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)

        conn = get_db_connection()
        try:
            where_clauses = ["report_type = 'daily'"]
            params = []
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s"); params.append(shop_id)
            if start_date:
                where_clauses.append("report_date >= %s"); params.append(start_date)
            if end_date:
                where_clauses.append("report_date <= %s"); params.append(end_date)
            where_sql = "WHERE " + " AND ".join(where_clauses)

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT
                        COUNT(*) AS record_count,
                        SUM(total_sales) AS sum_sales,
                        SUM(total_cost) AS sum_total_cost,
                        SUM(gross_profit) AS sum_gross_profit,
                        CASE WHEN SUM(total_sales)>0 THEN SUM(gross_profit)/SUM(total_sales) ELSE 0 END AS avg_gross_profit_rate,
                        SUM(headway_cost) AS sum_headway_cost,
                        CASE WHEN SUM(total_sales)>0 THEN SUM(headway_cost)/SUM(total_sales) ELSE 0 END AS avg_headway_ratio,
                        SUM(order_count) AS sum_orders,
                        SUM(ad_cost) AS sum_ad_cost,
                        SUM(refund_amount) AS sum_refund,
                        CASE WHEN SUM(total_sales)>0 THEN SUM(refund_amount)/SUM(total_sales) ELSE 0 END AS avg_refund_rate,
                        SUM(fba_fees) AS sum_fba_fees,
                        SUM(platform_fees) AS sum_platform_fees,
                        SUM(product_cost) AS sum_product_cost
                    FROM report_business
                    {where_sql}
                """, params)
                summary = cursor.fetchone()

            d = dict(summary) if summary else {}
            d["cost_breakdown"] = {
                "ad_cost": float(d.get("sum_ad_cost") or 0),
                "fba_fees": float(d.get("sum_fba_fees") or 0),
                "platform_fees": float(d.get("sum_platform_fees") or 0),
                "product_cost": float(d.get("sum_product_cost") or 0),
                "headway_cost": float(d.get("sum_headway_cost") or 0),
                "refund_amount": float(d.get("sum_refund") or 0),
            }

            return ({"status": "success", "data": _to_json_serializable(d)})
        finally:
            conn.close()
    except Exception as e:
        print(f"[business_summary] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def business_cost_breakdown(query_args):
    try:
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)

        conn = get_db_connection()
        try:
            where_clauses = ["report_type = 'daily'"]
            params = []
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s"); params.append(shop_id)
            if start_date:
                where_clauses.append("report_date >= %s"); params.append(start_date)
            if end_date:
                where_clauses.append("report_date <= %s"); params.append(end_date)
            where_sql = "WHERE " + " AND ".join(where_clauses)

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT
                        SUM(total_cost) AS total_cost,
                        SUM(ad_cost) AS ad_cost,
                        SUM(fba_fees) AS fba_fees,
                        SUM(platform_fees) AS platform_fees,
                        SUM(product_cost) AS product_cost,
                        SUM(headway_cost) AS headway_cost,
                        SUM(refund_amount) AS refund_amount
                    FROM report_business
                    {where_sql}
                """, params)
                row = cursor.fetchone()

            d = dict(row) if row else {}
            return ({"status": "success", "data": _to_json_serializable(d)})
        finally:
            conn.close()
    except Exception as e:
        print(f"[business_cost_breakdown] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def business_trend(query_args):
    try:
        report_type = query_args.get('type', '').strip() or 'daily'
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)

        conn = get_db_connection()
        try:
            where_clauses = ["report_type = 'daily'"]
            params = []
            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s"); params.append(shop_id)
            if start_date:
                where_clauses.append("report_date >= %s"); params.append(start_date)
            if end_date:
                where_clauses.append("report_date <= %s"); params.append(end_date)
            where_sql = "WHERE " + " AND ".join(where_clauses)

            if report_type == 'weekly':
                time_col = "CONCAT(MIN(report_date), '~', MAX(report_date)) AS time_label"
                group_expr = "YEARWEEK(report_date, 1)"
                order_sql = "ORDER BY MIN(report_date)"
            elif report_type == 'monthly':
                time_col = "DATE_FORMAT(MIN(report_date), '%%Y-%%m') AS time_label"
                group_expr = "DATE_FORMAT(report_date, '%%Y-%%m')"
                order_sql = "ORDER BY MIN(report_date)"
            else:
                time_col = "report_date AS time_label"
                group_expr = "report_date"
                order_sql = "ORDER BY report_date"

            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT {time_col},
                        SUM(total_sales) AS total_sales,
                        SUM(gross_profit) AS gross_profit,
                        CASE WHEN SUM(total_sales)>0 THEN SUM(gross_profit)/SUM(total_sales) ELSE 0 END AS gross_profit_rate,
                        SUM(headway_cost) AS headway_cost,
                        CASE WHEN SUM(total_sales)>0 THEN SUM(headway_cost)/SUM(total_sales) ELSE 0 END AS headway_ratio,
                        SUM(ad_cost) AS ad_cost,
                        SUM(order_count) AS order_count
                    FROM report_business
                    {where_sql}
                    GROUP BY {group_expr}
                    {order_sql}
                """, params)
                rows = cursor.fetchall()

            return ({"status": "success", "data": _to_json_serializable(rows)})
        finally:
            conn.close()
    except Exception as e:
        print(f"[business_trend] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def trigger_business_report(read_json):
    """
    手动触发经营日报生成

    请求体 (JSON):
        period   (必填) 日期，如 2026-05-18
        shop_id  (可选) 指定店铺，不传则所有店铺
    """
    try:
        data = read_json() or {}
        period = data.get('period', '').strip()
        shop_id = data.get('shop_id')

        if not period:
            return ({"status": "error", "message": "period 参数必填（如 2026-05-18）"}), 400

        if calendar.as_day(period)>calendar.closed_day():
            return dict(status='error',message='该站点业务日尚未结束'),400
        result = generate_business_daily(period, shop_id)
        return ({"status": "success", "message": "生成完成", "data": result})
    except Exception as e:
        print(f"[trigger_business_report] error: {e}")
        return ({"status": "error", "message": str(e)}), 500
