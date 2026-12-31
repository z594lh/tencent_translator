"""SKU 销售与历史趋势。"""
from services.permissions.shop_scope import current as shop_scope
from datetime import datetime, timedelta
from decimal import Decimal
from core.database import get_db_connection
from services import incident_center
from services.business_reports import calendar, periods
from services.inventory.decisions import attach_decisions, unknown as unknown_inventory_decision
from services.business_reports.sku_sales import generate_sku_sales
from services.business_reports.filters import _parse_pagination, _to_json_serializable


def list_sku_sales(query_args):
    """
    分页查询 SKU 销售数据列表

    查询参数:
        keyword     (可选) 模糊搜索 ASIN/SKU/品名
        sku         (可选) 精确 SKU
        shop_id     (可选) 逗号分隔的店铺ID
        sort_by     (可选) 排序字段，默认 sales_30d
        sort_dir    (可选) asc/desc，默认 desc
        page        (可选) 页码，默认 1
        page_size   (可选) 每页条数，默认 20，最大 100
    """
    selected = periods.shop_ids(query_args)
    try:
        keyword = query_args.get('keyword', '').strip() or None
        sku = query_args.get('sku', '').strip() or None
        sort_by = query_args.get('sort_by', 'sales_30d').strip()
        sort_dir = query_args.get('sort_dir', 'desc').strip().lower()
        page, page_size = _parse_pagination(query_args)
        page_size = min(100, page_size)
        decision_error = None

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
            with conn.cursor() as cursor:
                stores, meta = periods.scope(cursor, {})
            shops = [dict(id=a.id, shop_name=a.name, marketplace_id=a.market) for a in stores.values()]
            ids = tuple(sid for sid in stores if not selected or sid in selected)
            params = [ids or (None,)]
            where_clauses = ['1=1']
            if keyword:
                where_clauses.append("(asin LIKE %s OR sku LIKE %s OR product_name LIKE %s)")
                params.extend([f"%{keyword}%", f"%{keyword}%", f"%{keyword}%"])
            if sku:
                where_clauses.append("sku = %s")
                params.append(sku)

            where_sql = "WHERE " + " AND ".join(where_clauses)

            # 最新快照先按授权店铺取，每店每 SKU 一行，卡片和列表共享同一筛选。
            source = f'''FROM report_sku_sales r JOIN (
                SELECT shop_id,sku,MAX(report_date) report_date FROM report_sku_sales
                WHERE shop_id IN %s GROUP BY shop_id,sku
            ) latest USING(shop_id,sku,report_date) {where_sql}'''
            fields = ('stock','sales_30d','sales_ad_30d','sales_natural_30d','ad_revenue_30d',
                      'natural_revenue_30d','ad_cost_30d','profit_30d')
            sums = ','.join(f'COALESCE(SUM({k}),0) total_{k}' for k in fields)
            with conn.cursor() as cursor:
                cursor.execute(f'SELECT COUNT(*) AS total,MIN(r.report_date) first_day,MAX(r.report_date) last_day,SUM(total_revenue_30d) revenue,{sums} {source}',params)
                summary = cursor.fetchone()
                total = summary.pop('total')
                revenue = summary.pop('revenue') or 0
                for field in ('first_day', 'last_day'):
                    if summary[field]:
                        summary[field] = summary[field].isoformat()
                summary.update(total_revenue_30d=revenue,
                    avg_profit_rate_30d=periods.ratio(summary['total_profit_30d'],revenue),
                    avg_tacos=periods.ratio(summary['total_ad_cost_30d'],revenue),
                    avg_acos=periods.ratio(summary['total_ad_cost_30d'],summary['total_ad_revenue_30d']))
                cursor.execute(f'''SELECT r.* {source} ORDER BY r.{sort_by} {sort_dir},r.id
                    LIMIT %s OFFSET %s''',params+[page_size,(page-1)*page_size])
                rows = cursor.fetchall()
                for row in rows:
                    row.update(periods.store(stores[row['shop_id']]))

            # 当前页附加只读经营判断；失败不影响原报表金额/分页，不触发任何生成。
            try:
                with conn.cursor() as cursor:
                    attach_decisions(cursor, rows)
            except Exception as exc:
                decision_error = exc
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
                    "list": rows, "shops":shops, "skipped":meta["skipped"],
                    "summary":_to_json_serializable(summary),
                    "total": total,
                    "page": page,
                    "page_size": page_size,
                }
            })
        finally:
            conn.close()
            if decision_error is not None:
                for sid in {r['shop_id'] for r in rows}:
                    account = stores[sid]
                    incident_center.report('reports', 'sku_decision_unavailable', 'SKU 经营判断暂不可用',
                                           shop_id=sid, market=account.market, scope=account.scope,
                                           error=decision_error)
    except Exception:
        return {"status": "error", "message": "SKU 销售数据查询失败"}, 500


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

        if shop_id is not None and not shop_scope().allows(shop_id):
            return ({"status":"error","message":"没有该店铺的数据权限"}),403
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
                stores, meta = periods.scope(cursor, {})
                if shop_id is not None and shop_id not in stores:
                    return {"status":"error","message":"该店铺未启用或站点暂不支持经营日报"},400
                currency = meta['currency']
                ids = tuple(stores) or (None,)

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
                    cursor.execute("""
                        SELECT report_date,
                               SUM(sales_qty) AS sales_qty,
                               SUM(sales_amount) AS sales_amount,
                               SUM(ad_cost) AS ad_cost,
                               SUM(ad_sales) AS ad_sales,
                               SUM(ad_orders) AS ad_orders,
                               SUM(gross_profit) AS gross_profit
                        FROM sku_profit
                        WHERE shop_id IN %s AND sku = %s
                          AND report_date BETWEEN %s AND %s
                        GROUP BY report_date
                        ORDER BY report_date ASC
                    """, (ids, sku, start_d, end_d))
                    rows = cursor.fetchall()
                    stock = 0
                    cursor.execute(
                        "SELECT SUM(fulfillable_quantity) AS total FROM v_inventory_current WHERE seller_sku = %s AND shop_id IN %s",
                        (sku, ids))
                    inv = cursor.fetchone()
                    if inv and inv['total']:
                        stock = int(inv['total'] or 0)
                else:
                    cursor.execute("""
                        SELECT report_date, sku, asin, product_name,
                               sales_qty, sales_amount, avg_selling_price,
                               ad_cost, ad_sales, ad_orders, gross_profit, product_cost, fba_fees,
                               headway_cost, platform_fees, refund_amount, other_fees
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

            totals = {}
            if shop_id is not None:
                for field in ('sales_amount','gross_profit','ad_cost','product_cost','headway_cost','fba_fees',
                              'platform_fees','refund_amount','other_fees'):
                    totals[field] = sum((Decimal(str(r[field])) for r in rows), Decimal(0)) if rows and all(
                        r.get(field) is not None for r in rows) else None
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
                        for field in ('product_cost','headway_cost','fba_fees','platform_fees','refund_amount','other_fees'):
                            item[field] = float(r[field]) if r.get(field) is not None else None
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
                    "list": list_data, "totals":_to_json_serializable(totals),
                }
            })
        finally:
            conn.close()
    except Exception:
        return {"status": "error", "message": "SKU 趋势查询失败"}, 500
