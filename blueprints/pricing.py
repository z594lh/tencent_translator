"""
SKU 售价计算模块
根据成本结构反推建议售价
- 佣金比例按类目查表 (category_commission_rates)
- FBA 配送费按重量+尺寸查表 (fba_tier_fees)
- 汇率从 exchange_rates 表读取

【重构说明】
本模块所有底层成本计算（采购、头程、FBA、佣金）已下沉到 services/costing/profit.py，
此处仅保留 HTTP 接口层和售价反推公式，确保与报表模块成本逻辑完全一致。
"""
from flask import Blueprint, request
from blueprints.user_auth import login_required, permission_required

from services.costing import scenarios

pricing_bp = Blueprint('pricing', __name__, url_prefix='/api')


@pricing_bp.route('/pricing/calculate', methods=['POST'])
@login_required
@permission_required('pricing:calculate')
def calculate_price():
    return scenarios.calculate_price(request.get_json)


@pricing_bp.route('/pricing/profit-rate', methods=['POST'])
@login_required
@permission_required('pricing:calculate')
def calculate_profit_rate_api():
    return scenarios.calculate_profit_rate_api(request.get_json)
