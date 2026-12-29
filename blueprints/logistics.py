"""
货代管理与货代运单管理模块

路由一览:
  货代:
    GET     /api/logistics-providers                     货代列表（分页+搜索）
    POST    /api/logistics-providers                     创建货代
    GET     /api/logistics-providers/<id>                 货代详情
    PUT     /api/logistics-providers/<id>                 编辑货代
    PUT     /api/logistics-providers/batch-status         批量修改货代状态
    DELETE  /api/logistics-providers/<id>                 删除货代
  货代运单:
    GET     /api/logistics-waybills                      运单列表（分页+搜索）
    POST    /api/logistics-waybills                      创建运单
    GET     /api/logistics-waybills/<id>                  运单详情
    PUT     /api/logistics-waybills/<id>                  编辑运单
    PUT     /api/logistics-waybills/batch-status          批量修改运单状态
    DELETE  /api/logistics-waybills/<id>                  删除运单
    POST    /api/logistics-waybills/import                Excel 导入运单
    GET     /api/logistics-waybills/available-shipments   FBA 货件下拉列表
"""
# ============================================================
# 导入
# ============================================================

from flask import Blueprint, request
from blueprints.user_auth import login_required, permission_required

from services.logistics import imports
from services.logistics import waybills
from services.logistics import providers

logistics_bp = Blueprint('logistics', __name__, url_prefix='/api')


# ============================================================
# 工具函数
# ============================================================
# ============================================================
# 路由: 货代 列表 / 详情 / 新增 / 编辑 / 批量状态 / 删除
# ============================================================


# ============================================================
# 路由: 货代运单 列表 / 详情 / 新增 / 编辑 / 批量状态 / 删除
# ============================================================


# ============================================================
# 工具: Excel 导入
# ============================================================


@logistics_bp.route('/logistics-providers', methods=['GET'])
@login_required
@permission_required('logistics_providers:page')
def list_providers():
    return providers.list_providers(request.args)


@logistics_bp.route('/logistics-providers/<int:provider_id>', methods=['GET'])
@login_required
@permission_required('logistics_providers:page')
def get_provider(provider_id):
    return providers.get_provider(provider_id)


@logistics_bp.route('/logistics-providers', methods=['POST'])
@login_required
@permission_required('logistics_providers:create')
def create_provider():
    return providers.create_provider(request.get_json)


@logistics_bp.route('/logistics-providers/<int:provider_id>', methods=['PUT'])
@login_required
@permission_required('logistics_providers:edit')
def update_provider(provider_id):
    return providers.update_provider(request.get_json, provider_id)


@logistics_bp.route('/logistics-providers/batch-status', methods=['PUT'])
@login_required
@permission_required('logistics_providers:edit')
def batch_update_provider_status():
    return providers.batch_update_provider_status(request.get_json)


@logistics_bp.route('/logistics-providers/<int:provider_id>', methods=['DELETE'])
@login_required
@permission_required('logistics_providers:delete')
def delete_provider(provider_id):
    return providers.delete_provider(provider_id)


@logistics_bp.route('/logistics-waybills', methods=['GET'])
@login_required
@permission_required('logistics_waybills:page')
def list_waybills():
    return waybills.list_waybills(request.args)


@logistics_bp.route('/logistics-waybills/<int:waybill_id>', methods=['GET'])
@login_required
@permission_required('logistics_waybills:page')
def get_waybill(waybill_id):
    return waybills.get_waybill(waybill_id)


@logistics_bp.route('/logistics-waybills', methods=['POST'])
@login_required
@permission_required('logistics_waybills:create')
def create_waybill():
    return waybills.create_waybill(request.get_json)


@logistics_bp.route('/logistics-waybills/<int:waybill_id>', methods=['PUT'])
@login_required
@permission_required('logistics_waybills:edit')
def update_waybill(waybill_id):
    return waybills.update_waybill(request.get_json, waybill_id)


@logistics_bp.route('/logistics-waybills/batch-status', methods=['PUT'])
@login_required
@permission_required('logistics_waybills:edit')
def batch_update_waybill_status():
    return waybills.batch_update_waybill_status(request.get_json)


@logistics_bp.route('/logistics-waybills/<int:waybill_id>', methods=['DELETE'])
@login_required
@permission_required('logistics_waybills:delete')
def delete_waybill(waybill_id):
    return waybills.delete_waybill(waybill_id)


@logistics_bp.route('/logistics-waybills/import', methods=['POST'])
@login_required
@permission_required('logistics_waybills:import')
def import_waybills():
    return imports.import_waybills(request.form, request.files)
