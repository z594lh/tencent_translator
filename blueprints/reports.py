"""
报表模块 — 数据报表管理

简介: 提供经营报表、SKU 利润、库存周转、广告效果等模块的查询与生成接口。

前端接口:
  经营报表:
    GET    /api/reports/business                   分页查询经营报表（日/周/月，实时聚合日报）
    GET    /api/reports/business/summary            经营报表汇总统计
    GET    /api/reports/business/trend              经营趋势（销售额/毛利走势）
    POST   /api/reports/business/generate           手动生成经营日报
  SKU 利润表:
    GET    /api/reports/sku-profit                  分页查询 SKU 利润列表
    GET    /api/reports/sku-profit/summary          SKU 利润汇总统计
    GET    /api/reports/sku-profit/top              SKU 利润排行
    POST   /api/reports/sku-profit/generate         手动触发生成
  库存周转:
    GET    /api/reports/inventory-turnover           分页查询库存周转列表
    GET    /api/reports/inventory-turnover/stats     库存周转统计
    POST   /api/reports/inventory-turnover/generate  手动触发生成
    POST   /api/reports/inventory-turnover/batch-update-status  批量更新库存状态
  SKU 销售数据:
    GET    /api/reports/sku-sales                    分页查询 SKU 销售数据列表
    GET    /api/reports/sku-sales/trend              单个 SKU 每日销售趋势（销量/广告费/利润/ACOS/TACOS）
    GET    /api/reports/sku-sales/operations         单店 SKU 运营历史和逐日记录数
    POST   /api/reports/sku-sales/generate           手动触发全量生成
    POST   /api/reports/sku-sales/generate/<sku>     手动触发单个 SKU 生成
  数据导入:
    POST   /api/reports/ad-spend/import              导入广告费明细
    POST   /api/reports/refund/import                导入退款明细
  生成日志:
    GET    /api/reports/generation-logs              查询报表生成日志
  广告效果报表:
    GET    /api/reports/advertising                  分页查询广告效果报表（日/周/月，实时聚合日报）
    GET    /api/reports/advertising/summary          广告效果汇总统计
    GET    /api/reports/advertising/trend            广告效果趋势
    POST   /api/reports/advertising/generate         手动生成广告日报
  一键生成:
    POST   /api/reports/generate-yesterday           一键生成昨日全部报表

数据生成: services/business_reports/generation.py（定时任务自动跑 + 本模块支持手动触发）
"""

from flask import Blueprint, request, jsonify

from blueprints.user_auth import login_required, permission_required
from services.cron_tasks.execution import resource_guard
from services.business_reports.turnover import generate_inventory_turnover
from services.business_reports.generation import generate_yesterday_reports

from services.storage_fees import breakdown
from services.advertising.reports import details
from services.advertising.reports import summary, hierarchy
from services.business_reports import logs
from services.business_reports import imports
from services.business_reports import sales_queries
from services.operation_history import service as operation_history
from services.business_reports import turnover_queries
from services.business_reports import profit_queries
from services.business_reports import overview, portfolio

from services.storage_fees.breakdown import _require_shop_id_from_args

reports_bp = Blueprint('reports', __name__, url_prefix='/api')


# ============================================================
# 库存周转生成入口
# ============================================================

@reports_bp.route('/reports/inventory-turnover/generate', methods=['POST'])
@login_required
@permission_required('reports:generate')
@resource_guard('reporting')
def trigger_inventory_turnover():
    """
    手动触发库存周转生成

    请求体 (JSON):
        shop_id (可选) 指定店铺
    """
    return _rebuild_turnover(allow_all=True)


@reports_bp.route('/reports/inventory-turnover/batch-update-status', methods=['POST'])
@login_required
@permission_required('reports:edit')
@permission_required('reports:generate')
@resource_guard('reporting')
def batch_update_inventory_status():
    """
    批量更新库存状态

    简介: 根据当前库存和日均销量重新计算 stock_status 和建议补货量。

    请求体 (JSON):
        shop_id (必填) 店铺ID
    """
    return _rebuild_turnover(allow_all=False)


def _rebuild_turnover(*, allow_all):
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify(status='error', message='请提交店铺参数'), 400
    sid = data.get('shop_id')
    if sid is None and not allow_all:
        return jsonify(status='error', message='缺少 shop_id'), 400
    if sid is not None:
        if not str(sid).isascii() or not str(sid).isdigit() or len(str(sid)) > 10 or int(sid) <= 0:
            return jsonify(status='error', message='店铺编号无效'), 400
        sid = int(sid)
    try:
        # 网页重算仅更新数据。预警由定时任务发送，避免反复刷新时重复通知。
        result = generate_inventory_turnover(sid, notify=False)
        return jsonify(status='success', message='生成完成', data=result)
    except Exception as e:
        print(f"[trigger_inventory_turnover] error: {e}")
        return jsonify(status='error', message='周转报表生成异常，请核对各店铺生成记录'), 500


# ============================================================
# 7. 一键生成昨日全部报表
# ============================================================

@reports_bp.route('/reports/generate-yesterday', methods=['POST'])
@login_required
@permission_required('reports:generate')
@resource_guard('reporting')
def trigger_yesterday_reports():
    """
    一键生成最近10天全部报表

    简介: 生成最近10天日报 + SKU利润 + 库存周转 + 最近10天广告日报，
          并检查是否需要生最近3周周报（周三）或最近2个月月报（3号）。
    """
    try:
        results = generate_yesterday_reports()
        return jsonify({"status": "success", "message": "报表生成完成", "data": results})
    except Exception as e:
        print(f"[trigger_yesterday_reports] error: {e}")
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# FBA 月度仓储费 / 详情 / 导出
# ============================================================

@reports_bp.route('/reports/fba-storage-fees/monthly-trend', methods=['GET'])
@login_required
@permission_required('reports:page')
def fba_storage_fee_monthly_trend():
    """当前店铺截至最新计费月的12个月趋势，币种独立，不执行同步。"""
    from services.storage_fees.trend import monthly_trend
    try:
        shop_id = _require_shop_id_from_args(request.args)
        if shop_id <= 0:
            raise ValueError('shop_id 必须是正整数')
    except ValueError as error:
        return jsonify({'status': 'error', 'message': str(error)}), 400
    result = jsonify({'status': 'success', 'data': monthly_trend(shop_id)})
    result.headers['Cache-Control'] = 'no-store'
    return result


@reports_bp.route('/reports/fba-storage-fees/workspace/<view>', methods=['GET'])
@login_required
@permission_required('reports:page')
def storage_monthly_workspace(view):
    """仓储费月表、SKU、仓库及条件预测；业务归集集中在Service。"""
    from services import storage_fees
    handlers = {'months': storage_fees.history, 'skus': storage_fees.sku_list, 'ages': storage_fees.current_ages,
                'warehouses': storage_fees.warehouse_detail, 'forecast': storage_fees.forecast}
    if view not in handlers:
        return jsonify({'status': 'error', 'message': '查询类型不存在'}), 404
    try:
        shop_id = _require_shop_id_from_args(request.args)
        if shop_id <= 0:
            raise ValueError('shop_id必须为正整数')
        result = handlers[view](shop_id, request.args)
        response = jsonify({'status': 'success', 'data': result})
        response.headers['Cache-Control'] = 'no-store'
        return response
    except ValueError as error:
        return jsonify({'status': 'error', 'message': str(error)}), 400


@reports_bp.route('/reports/fba-storage-fees/analysis', methods=['GET'])
@login_required
@permission_required('reports:page')
def storage_cost_worklist():
    from services.storage_fees.analysis import worklist
    from services.permissions.catalog import get_user_permission_codes
    try:
        result = worklist(_require_shop_id_from_args(request.args), request.args)
        result['can_sync'] = 'amazon_finances:sync' in get_user_permission_codes(request.current_user['id'])
        response = jsonify({'status': 'success', 'data': result})
        response.headers['Cache-Control'] = 'no-store'
        return response
    except ValueError as error:
        return jsonify({'status': 'error', 'message': str(error)}), 400


@reports_bp.route('/reports/fba-storage-fees/analysis/detail', methods=['GET'])
@login_required
@permission_required('reports:page')
def storage_cost_detail():
    from services.storage_fees.analysis import detail
    try:
        result = detail(_require_shop_id_from_args(request.args), request.args)
        response = jsonify({'status': 'success', 'data': result})
        response.headers['Cache-Control'] = 'no-store'
        return response
    except ValueError as error:
        return jsonify({'status': 'error', 'message': str(error)}), 400


@reports_bp.route('/reports/fba-storage-fees/analysis/sync', methods=['POST'])
@login_required
@permission_required('reports:page')
@permission_required('amazon_finances:sync')
@resource_guard('storage_fees')
def storage_cost_sync():
    from services.storage_fees.analysis_reports import advance
    data = request.get_json(silent=True)
    try:
        if not isinstance(data, dict) or set(data) - {'shop_id', 'kind', 'month', 'action'}:
            raise ValueError('仅接受指定店铺、资料类型、月份和创建/检查操作')
        shop_id = data.get('shop_id')
        if isinstance(shop_id, bool) or not str(shop_id).isdigit() or int(shop_id) <= 0:
            raise ValueError('shop_id必须为正整数')
        result = advance(int(shop_id), data.get('kind'), data.get('month'), data.get('action'))
        response = jsonify({'status': 'success', 'data': result})
        response.headers['Cache-Control'] = 'no-store'
        return response
    except ValueError as error:
        return jsonify({'status': 'error', 'message': str(error)}), 400


@reports_bp.get('/reports/business/workspace')
@login_required
@permission_required('reports:page')
def business_workspace():
    return jsonify(status='success', data=portfolio.workspace(request.args))


@reports_bp.route('/reports/business', methods=['GET'])
@login_required
@permission_required('reports:page')
def list_business_reports():
    return overview.list_business_reports(request.args)


@reports_bp.route('/reports/business/summary', methods=['GET'])
@login_required
@permission_required('reports:page')
def business_summary():
    return overview.business_summary(request.args)


@reports_bp.route('/reports/business/cost-breakdown', methods=['GET'])
@login_required
@permission_required('reports:page')
def business_cost_breakdown():
    return overview.business_cost_breakdown(request.args)


@reports_bp.route('/reports/business/trend', methods=['GET'])
@login_required
@permission_required('reports:page')
def business_trend():
    return overview.business_trend(request.args)


@reports_bp.route('/reports/business/generate', methods=['POST'])
@login_required
@permission_required('reports:generate')
@resource_guard('reporting')
def trigger_business_report():
    return overview.trigger_business_report(request.get_json)


@reports_bp.route('/reports/sku-profit', methods=['GET'])
@login_required
@permission_required('reports:page')
def list_sku_profit():
    return profit_queries.list_sku_profit(request.args)


@reports_bp.route('/reports/sku-profit/summary', methods=['GET'])
@login_required
@permission_required('reports:page')
def sku_profit_summary():
    return profit_queries.sku_profit_summary(request.args)


@reports_bp.route('/reports/sku-profit/top', methods=['GET'])
@login_required
@permission_required('reports:page')
def sku_profit_top():
    return profit_queries.sku_profit_top(request.args)


@reports_bp.route('/reports/sku-profit/aggregate', methods=['GET'])
@login_required
@permission_required('reports:page')
def sku_profit_aggregate():
    return profit_queries.sku_profit_aggregate(request.args)


@reports_bp.route('/reports/sku-profit/generate', methods=['POST'])
@login_required
@permission_required('reports:generate')
@resource_guard('reporting')
def trigger_sku_profit():
    return profit_queries.trigger_sku_profit(request.get_json)


@reports_bp.route('/reports/inventory-turnover', methods=['GET'])
@login_required
@permission_required('reports:page')
def list_inventory_turnover():
    return turnover_queries.list_inventory_turnover(request.args)


@reports_bp.route('/reports/inventory-turnover/by-status', methods=['GET'])
@login_required
@permission_required('reports:page')
def inventory_turnover_by_status():
    return turnover_queries.inventory_turnover_by_status(request.args)


@reports_bp.route('/reports/inventory-turnover/stats', methods=['GET'])
@login_required
@permission_required('reports:page')
def inventory_turnover_stats():
    return turnover_queries.inventory_turnover_stats(request.args)


@reports_bp.route('/reports/sku-sales', methods=['GET'])
@login_required
@permission_required('reports:page')
def list_sku_sales():
    return sales_queries.list_sku_sales(request.args)


@reports_bp.route('/reports/sku-sales/generate', methods=['POST'])
@login_required
@permission_required('reports:generate')
@resource_guard('reporting')
def trigger_sku_sales():
    return sales_queries.trigger_sku_sales(request.get_json)


@reports_bp.route('/reports/sku-sales/generate/<sku>', methods=['POST'])
@login_required
@permission_required('reports:generate')
@resource_guard('reporting')
def trigger_sku_sales_single(sku):
    return sales_queries.trigger_sku_sales_single(request.get_json, sku)


@reports_bp.get('/reports/sku-sales/operations')
@login_required
@permission_required('reports:page')
@permission_required('amazon_listings:page')
def sku_operation_history():
    # Listing 历史和 CPC 查询当前均使用 amazon_listings:page，报表权限不能单独读取记录或数量。
    response = jsonify(status='success', data=operation_history.query(request.args))
    response.cache_control.no_store = True
    return response


@reports_bp.route('/reports/sku-sales/trend', methods=['GET'])
@login_required
@permission_required('reports:page')
def sku_sales_trend():
    return sales_queries.sku_sales_trend(request.args)


@reports_bp.route('/reports/ad-spend/import', methods=['POST'])
@login_required
@permission_required('reports:edit')
def import_ad_spend():
    return imports.import_ad_spend(request.get_json)


@reports_bp.route('/reports/refund/import', methods=['POST'])
@login_required
@permission_required('reports:edit')
def import_refund_records():
    return imports.import_refund_records(request.get_json)


@reports_bp.route('/reports/generation-logs', methods=['GET'])
@login_required
@permission_required('reports:page')
def list_generation_logs():
    return logs.list_generation_logs(request.args)


@reports_bp.get('/reports/advertising/workspace')
@login_required
@permission_required('reports_advertising:page')
def advertising_workspace():
    return jsonify(status='success', data=hierarchy.workspace(request.args))


@reports_bp.route('/reports/advertising', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def list_advertising_reports():
    return summary.list_advertising_reports(request.args)


@reports_bp.route('/reports/advertising/summary', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def advertising_summary():
    return summary.advertising_summary(request.args)


@reports_bp.route('/reports/advertising/trend', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def advertising_trend():
    return summary.advertising_trend(request.args)


@reports_bp.route('/reports/advertising/daily/tree', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def advertising_daily_tree():
    return summary.advertising_daily_tree(request.args)


@reports_bp.route('/reports/advertising/daily', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def advertising_daily():
    return summary.advertising_daily(request.args)


@reports_bp.route('/reports/advertising/daily/<date>/campaigns', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def advertising_daily_campaigns(date):
    return summary.advertising_daily_campaigns(request.args, date)


@reports_bp.route('/reports/advertising/daily/<date>/campaigns/<campaign_id>/ad-groups', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def advertising_daily_ad_groups(date, campaign_id):
    return summary.advertising_daily_ad_groups(request.args, date, campaign_id)


@reports_bp.route('/reports/advertising/daily/<date>/campaigns/<campaign_id>/ad-groups/<ad_group_id>/products', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def advertising_daily_products(date, campaign_id, ad_group_id):
    return summary.advertising_daily_products(request.args, date, campaign_id, ad_group_id)


@reports_bp.route('/reports/advertising/generate', methods=['POST'])
@login_required
@permission_required('reports_advertising:generate')
@resource_guard('reporting')
def trigger_advertising_report():
    return summary.trigger_advertising_report(request.get_json)


@reports_bp.route('/reports/advertising/search-terms', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def list_search_terms():
    return details.list_search_terms(request.args)


@reports_bp.route('/reports/advertising/targeting', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def list_targeting():
    return details.list_targeting(request.args)


@reports_bp.route('/reports/advertising/campaigns', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def list_campaigns_detail():
    return details.list_campaigns_detail(request.args)


@reports_bp.route('/reports/advertising/products', methods=['GET'])
@login_required
@permission_required('reports_advertising:page')
def list_products_detail():
    return details.list_products_detail(request.args)


@reports_bp.route('/reports/fba-storage-fees', methods=['GET'])
@login_required
@permission_required('reports:page')
def list_fba_storage_fees():
    return breakdown.list_fba_storage_fees(request.args)


@reports_bp.route('/reports/fba-storage-fees/export', methods=['GET'])
@login_required
@permission_required('reports:page')
def export_fba_storage_fees():
    return breakdown.export_fba_storage_fees(request.args)


@reports_bp.route('/reports/fba-storage-fees/by-sku', methods=['GET'])
@login_required
@permission_required('reports:page')
def list_fba_storage_fees_by_sku():
    return breakdown.list_fba_storage_fees_by_sku(request.args)


@reports_bp.route('/reports/fba-storage-fees/by-sku/detail', methods=['GET'])
@login_required
@permission_required('reports:page')
def detail_fba_storage_fees_by_sku():
    return breakdown.detail_fba_storage_fees_by_sku(request.args)


@reports_bp.route('/reports/fba-storage-fees/by-sku/export', methods=['GET'])
@login_required
@permission_required('reports:page')
def export_fba_storage_fees_by_sku():
    return breakdown.export_fba_storage_fees_by_sku(request.args)


@reports_bp.get('/reports/business/calendar')
@login_required
@permission_required('reports:page')
def business_calendar():
    return overview.business_calendar(request.args)


@reports_bp.get('/reports/business/pending')
@login_required
@permission_required('reports:page')
@permission_required('amazon_orders:page')
def business_pending():
    return overview.business_pending(request.args)
