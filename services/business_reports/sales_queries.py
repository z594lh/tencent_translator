"""SKU 销售与历史趋势。"""
from services.permissions.shop_scope import current as shop_scope
from datetime import datetime, timedelta
from decimal import Decimal
from core.database import get_db_connection
from services.business_reports import calendar, checks, changes
from services.inventory.decisions import attach_decisions, unknown as unknown_inventory_decision
from services.business_reports.sku_sales import generate_sku_sales
from services.business_reports.filters import _parse_pagination, _get_shop_id_optional, _marketplace_currency


def list_sku_sales(query_args):
    """
    分页查询 SKU 销售数据列表

    查询参数:
        keyword     (可选) 模糊搜索 ASIN/SKU/品名
        sku         (可选) 精确 SKU
        shop_id     (可选) 店铺ID
        sort_by     (可选) 排序字段，默认 sales_30d
        sort_dir    (可选) asc/desc，默认 desc
        page        (可选) 页码，默认 1
        page_size   (可选) 每页条数，默认 20，最大 100
    """
    try:
        keyword = query_args.get('keyword', '').strip() or None
        sku = query_args.get('sku', '').strip() or None
        shop_id = _get_shop_id_optional(query_args)
        sort_by = query_args.get('sort_by', 'sales_30d').strip()
        sort_dir = query_args.get('sort_dir', 'desc').strip().lower()
        page, page_size = _parse_pagination(query_args)

        allowed_sorts = {
            'stock',
            'total_revenue_1d', 'total_revenue_3d', 'total_revenue_7d', 'total_revenue_14d', 'total_revenue_30d',
            'sales_1d', 'sales_3d', 'sales_7d', 'sales_14d', 'sales_30d',
            'sales_ad_1d', 'sales_ad_3d', 'sales_ad_7d', 'sales_ad_14d', 'sales_ad_30d',
            'sales_natural_1d', 'sales_natural_3d', 'sales_natural_7d', 'sales_natural_14d', 'sales_natural_30d',
            'ad_revenue_1d', 'ad_revenue_3d', 'ad_revenue_7d', 'ad_revenue_14d', 'ad_revenue_30d',
            'natural_revenue_1d', 'natural_revenue_3d', 'natural_revenue_7d', 'natural_revenue_14d', 'natural_revenue_30d',
            'ad_cost_1d', 'ad_cost_3d', 'ad_cost_7d', 'ad_cost_14d', 'ad_cost_30d',
            'cpc', 'cvr', 'acos', 'tacos',
            'sell_price', 'promo_price',
            'profit_1d', 'profit_rate_1d', 'profit_3d', 'profit_rate_3d',
            'profit_7d', 'profit_rate_7d', 'profit_14d', 'profit_rate_14d',
            'profit_30d', 'profit_rate_30d',
            'report_date',
        }
        if sort_by not in allowed_sorts:
            sort_by = 'sales_30d'
        if sort_dir not in ('asc', 'desc'):
            sort_dir = 'desc'

        conn = get_db_connection()
        try:
            where_clauses = ["report_date = (SELECT MAX(report_date) FROM report_sku_sales AS sub WHERE sub.shop_id = report_sku_sales.shop_id AND sub.sku = report_sku_sales.sku)"]
            params = []

            where_clauses.append(shop_scope().condition('shop_id'))
            if shop_id is not None:
                where_clauses.append("shop_id = %s")
                params.append(shop_id)
            if keyword:
                where_clauses.append("(asin LIKE %s OR sku LIKE %s OR product_name LIKE %s)")
                params.extend([f"%{keyword}%", f"%{keyword}%", f"%{keyword}%"])
            if sku:
                where_clauses.append("sku = %s")
                params.append(sku)

            where_sql = "WHERE " + " AND ".join(where_clauses)

            with conn.cursor() as cursor:
                cursor.execute(f"SELECT COUNT(*) AS total FROM report_sku_sales {where_sql}", params)
                total = cursor.fetchone()['total']

            offset = (page - 1) * page_size
            with conn.cursor() as cursor:
                sql = f"""
                    SELECT * FROM report_sku_sales
                    {where_sql}
                    ORDER BY {sort_by} {sort_dir}
                    LIMIT %s OFFSET %s
                """
                cursor.execute(sql, params + [page_size, offset])
                rows = cursor.fetchall()

            # 当前页附加只读经营判断；失败不影响原报表金额/分页，不触发任何生成。
            try:
                with conn.cursor() as cursor:
                    attach_decisions(cursor, rows)
            except Exception:
                for row in rows:
                    row['inventory_decision'] = unknown_inventory_decision('经营判断暂不可用，请稍后重新查询')

            for row in rows:
                for k in ('report_date', 'created_at', 'updated_at'):
                    if k in row and row[k] is not None:
                        row[k] = str(row[k])
                decimal_cols = (
                    'total_revenue_1d', 'total_revenue_3d', 'total_revenue_7d', 'total_revenue_14d', 'total_revenue_30d',
                    'ad_revenue_1d', 'ad_revenue_3d', 'ad_revenue_7d', 'ad_revenue_14d', 'ad_revenue_30d',
                    'natural_revenue_1d', 'natural_revenue_3d', 'natural_revenue_7d', 'natural_revenue_14d', 'natural_revenue_30d',
                    'ad_cost_1d', 'ad_cost_3d', 'ad_cost_7d', 'ad_cost_14d', 'ad_cost_30d',
                    'cpc', 'cvr', 'acos', 'tacos',
                    'sell_price', 'promo_price',
                    'profit_1d', 'profit_rate_1d', 'profit_3d', 'profit_rate_3d',
                    'profit_7d', 'profit_rate_7d', 'profit_14d', 'profit_rate_14d',
                    'profit_30d', 'profit_rate_30d',
                )
                for k in decimal_cols:
                    if k in row and row[k] is not None:
                        row[k] = float(row[k])

            return ({
                "status": "success",
                "data": {
                    "list": rows,
                    "total": total,
                    "page": page,
                    "page_size": page_size,
                }
            })
        finally:
            conn.close()
    except Exception as e:
        print(f"[list_sku_sales] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def trigger_sku_sales(read_json):
    """
    手动触发 SKU 销售数据全量生成

    请求体 (JSON):
        report_date  (可选) 报告生成日期（PDT时间），默认 PDT 昨天，格式 YYYY-MM-DD
        shop_id      (可选) 指定店铺
    """
    try:
        data = read_json() or {}
        report_date = data.get('report_date', '').strip() or None
        shop_id = data.get('shop_id')

        if not report_date:
            report_date = str(calendar.closed_day())

        result = generate_sku_sales(report_date, shop_id)
        return ({"status": "success", "message": f"生成完成，{result['affected_rows']} 条", "data": result})
    except Exception as e:
        print(f"[trigger_sku_sales] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def trigger_sku_sales_single(read_json, sku):
    """
    手动触发单个 SKU 的销售数据生成

    请求体 (JSON):
        report_date  (可选) 报告生成日期（PDT时间），默认 PDT 昨天
        shop_id      (必填) 店铺ID
    """
    try:
        data = read_json() or {}
        report_date = data.get('report_date', '').strip() or None
        shop_id = data.get('shop_id')

        if not shop_id:
            return ({"status": "error", "message": "shop_id 必填"}), 400
        if not report_date:
            report_date = str(calendar.closed_day())

        # 限制生成范围到指定 SKU
        result = generate_sku_sales(report_date, shop_id, sku_filter=sku)
        return ({"status": "success", "message": "生成完成", "data": result})
    except Exception as e:
        print(f"[trigger_sku_sales_single] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def sku_sales_trend(query_args):
    """
    获取单个 SKU 的每日销售趋势（销量/广告费/利润/ACOS/TACOS）

    简介: 按天返回指定 SKU 在日期范围内的销售、广告费、利润、ACOS、TACOS，
          数据来源于 sku_profit 每日聚合表，缺失日期补零保证折线连续。
          每行额外返回 has_report 区分真实日报与补零行，新每日窗口据此显示空值。
          传 shop_id 时返回单个店铺数据；不传 shop_id 时返回该 SKU 跨全部店铺
          按日聚合的数据（ACOS/TACOS 用当日求和值重新计算，不取平均）。

    查询参数:
        sku           (必填) SKU 编号
        shop_id       (可选) 店铺 ID；不传/为空时聚合全部店铺
        start_date    (可选) 起始日期 YYYY-MM-DD
        end_date      (可选) 结束日期 YYYY-MM-DD
        days          (可选) 快捷天数（7/14/30/60），与 start_date/end_date 互斥，默认 30，最大 90
        end_at_latest (可选) 1=以同店铺/SKU最新日报截至，必须传shop_id且不可传显式日期
    """
    try:
        sku = query_args.get('sku', '').strip()
        shop_id_raw = query_args.get('shop_id', '').strip()
        start_date = query_args.get('start_date', '').strip() or None
        end_date = query_args.get('end_date', '').strip() or None
        days_raw = query_args.get('days', '').strip() or None
        end_at_latest = query_args.get('end_at_latest', '').strip() == '1'

        if not sku:
            return ({"status": "error", "message": "缺少必要参数：sku"}), 400

        shop_id = None
        if shop_id_raw:
            try:
                shop_id = int(shop_id_raw)
            except (TypeError, ValueError):
                return ({"status": "error", "message": "shop_id 格式错误"}), 400

        if end_at_latest and (shop_id is None or start_date or end_date):
            return ({"status": "error", "message": "按最新日报查询必须指定店铺，且不能同时指定起止日期"}), 400

        today = calendar.closed_day() + calendar.DAY
        if start_date or end_date:
            try:
                start_d = datetime.strptime(start_date, '%Y-%m-%d').date() if start_date else today - timedelta(days=30)
                end_d = datetime.strptime(end_date, '%Y-%m-%d').date() if end_date else today - timedelta(days=1)
            except ValueError:
                return ({"status": "error", "message": "start_date/end_date 格式应为 YYYY-MM-DD"}), 400
        else:
            if days_raw:
                try:
                    days = int(days_raw)
                except (TypeError, ValueError):
                    days = 30
            else:
                days = 30
            if days < 1 or days > 90:
                days = 30
            end_d = today - timedelta(days=1)
            start_d = end_d - timedelta(days=days - 1)

        if start_d > end_d:
            return ({"status": "error", "message": "start_date 不能晚于 end_date"}), 400
        if (end_d - start_d).days > 90:
            return ({"status": "error", "message": "日期范围不能超过 90 天"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                if shop_id is not None:
                    cursor.execute(
                        "SELECT id, region, marketplace_id FROM amazon_shops WHERE id = %s AND status = 1",
                        (shop_id,))
                    shop = cursor.fetchone()
                    if not shop:
                        return ({"status": "error", "message": "店铺不存在或已停用"}), 400
                    currency = _marketplace_currency(shop.get('marketplace_id') or shop.get('region'))
                else:
                    cursor.execute(
                        "SELECT region, marketplace_id FROM amazon_shops WHERE status = 1 AND " + shop_scope().condition("id") + " ORDER BY is_default DESC LIMIT 1")
                    default_shop = cursor.fetchone()
                    currency = _marketplace_currency(
                        (default_shop.get('marketplace_id') if default_shop else None) or
                        (default_shop.get('region') if default_shop else None))

                if end_at_latest:
                    # 仅按当前店铺和SKU的源日报确定截至，不能使用其他SKU或汇总生成日期。
                    cursor.execute('SELECT MAX(report_date) AS latest_date FROM sku_profit WHERE shop_id=%s AND sku=%s', (shop_id, sku))
                    latest_date = cursor.fetchone()['latest_date']
                    if latest_date is None:
                        return ({"status": "success", "message": "ok", "data": {
                            "sku": sku, "shop_id": shop_id, "currency": currency,
                            "start_date": None, "end_date": None, "last_report_date": None, "list": []}})
                    end_d = latest_date
                    start_d = end_d - timedelta(days=days - 1)

                if shop_id is None:
                    cursor.execute(f"""
                        SELECT report_date,
                               SUM(sales_qty) AS sales_qty,
                               SUM(sales_amount) AS sales_amount,
                               SUM(ad_cost) AS ad_cost,
                               SUM(ad_sales) AS ad_sales,
                               SUM(ad_orders) AS ad_orders,
                               SUM(gross_profit) AS gross_profit
                        FROM sku_profit
                        WHERE {shop_scope().condition('shop_id')} AND sku = %s
                          AND report_date BETWEEN %s AND %s
                        GROUP BY report_date
                        ORDER BY report_date ASC
                    """, (sku, start_d, end_d))
                    rows = cursor.fetchall()
                    stock = 0
                    cursor.execute(
                        "SELECT SUM(fulfillable_quantity) AS total FROM v_inventory_current WHERE seller_sku = %s AND " + shop_scope().condition("shop_id"),
                        (sku,))
                    inv = cursor.fetchone()
                    if inv and inv['total']:
                        stock = int(inv['total'] or 0)
                else:
                    cursor.execute("""
                        SELECT report_date, sku, asin, product_name,
                               sales_qty, sales_amount, avg_selling_price,
                               ad_cost, ad_sales, ad_orders, gross_profit
                        FROM sku_profit
                        WHERE shop_id = %s AND sku = %s
                          AND report_date BETWEEN %s AND %s
                        ORDER BY report_date ASC
                    """, (shop_id, sku, start_d, end_d))
                    rows = cursor.fetchall()
                    stock = 0
                    cursor.execute(
                        "SELECT fulfillable_quantity FROM v_inventory_current WHERE shop_id = %s AND seller_sku = %s LIMIT 1",
                        (shop_id, sku))
                    inv = cursor.fetchone()
                    if inv:
                        stock = int(inv['fulfillable_quantity'] or 0)

            data_map = {str(r['report_date']): r for r in rows}

            list_data = []
            cur_date = start_d
            while cur_date <= end_d:
                key = str(cur_date)
                r = data_map.get(key)
                if r:
                    sales_qty = int(r['sales_qty'] or 0)
                    sales_amount = Decimal(str(r['sales_amount'] or 0))
                    ad_cost = Decimal(str(r['ad_cost'] or 0))
                    ad_sales = Decimal(str(r['ad_sales'] or 0))
                    ad_orders = int(r['ad_orders'] or 0)
                    gross_profit = Decimal(str(r['gross_profit'] or 0))
                    acos = (ad_cost / ad_sales) if ad_sales > 0 else Decimal('0')
                    tacos = (ad_cost / sales_amount) if sales_amount > 0 else Decimal('0')
                    item = {
                        'date': key,
                        'sales': sales_qty,
                        'sales_ad': ad_orders,
                        'sales_natural': sales_qty - ad_orders,
                        'revenue': float(sales_amount),
                        'ad_revenue': float(ad_sales),
                        'natural_revenue': float(sales_amount - ad_sales),
                        'ad_cost': float(ad_cost),
                        'profit': float(gross_profit),
                        'acos': round(float(acos), 4),
                        'tacos': round(float(tacos), 4),
                    }
                    if shop_id is not None:
                        item['sell_price'] = float(Decimal(str(r.get('avg_selling_price') or 0)))
                        item['stock'] = stock
                else:
                    item = {
                        'date': key,
                        'sales': 0,
                        'sales_ad': 0,
                        'sales_natural': 0,
                        'revenue': 0,
                        'ad_revenue': 0,
                        'natural_revenue': 0,
                        'ad_cost': 0,
                        'profit': 0,
                        'acos': 0,
                        'tacos': 0,
                    }
                    if shop_id is not None:
                        item['sell_price'] = 0
                        item['stock'] = stock
                # 兼容旧补零响应，同时让每日明细区分真实零值与没有日报。
                item['has_report'] = r is not None
                list_data.append(item)
                cur_date += timedelta(days=1)

            return ({
                "status": "success",
                "message": "ok",
                "data": {
                    "sku": sku,
                    "shop_id": shop_id,
                    "currency": currency,
                    "start_date": str(start_d),
                    "end_date": str(end_d),
                    "last_report_date": str(end_d) if end_at_latest else None,
                    "list": list_data,
                }
            })
        finally:
            conn.close()
    except Exception as e:
        print(f"[sku_sales_trend] error: {e}")
        return ({"status": "error", "message": str(e)}), 500
