"""
供应商管理模块 — 供应商 CRUD + 进货单 CRUD

路由一览:
  供应商:
    GET     /api/suppliers                      供应商列表（分页+搜索）
    POST    /api/suppliers                      创建供应商
    GET     /api/suppliers/<id>                  供应商详情
    PUT     /api/suppliers/<id>                  编辑供应商
    PUT     /api/suppliers/batch-status          批量修改供应商状态
    DELETE  /api/suppliers/<id>                  删除供应商
  进货单:
    GET     /api/purchase-orders                 进货单列表（分页+搜索）
    POST    /api/purchase-orders                 创建进货单（含明细）
    GET     /api/purchase-orders/<id>            进货单详情（含明细）
    PUT     /api/purchase-orders/<id>            编辑进货单（含明细）
    PUT     /api/purchase-orders/batch-status    批量修改进货单状态
    DELETE  /api/purchase-orders/<id>            删除进货单
"""
# ============================================================
# 导入
# ============================================================
from flask import Blueprint, request

from blueprints.user_auth import login_required, permission_required

from services.procurement import orders
from services.procurement import suppliers

supplier_bp = Blueprint('supplier', __name__, url_prefix='/api')


# ============================================================
# 工具函数
# ============================================================
# ============================================================
# 路由: 供应商 列表 / 详情 / 新增 / 编辑 / 批量状态 / 删除
# ============================================================


# ============================================================
# 路由: 进货单 列表 / 详情 / 新增 / 编辑 / 批量状态 / 删除
# ============================================================


@supplier_bp.route('/suppliers', methods=['GET'])
@login_required
@permission_required('suppliers:page')
def list_suppliers():
    return suppliers.list_suppliers(request.args)


@supplier_bp.route('/suppliers/<int:supplier_id>', methods=['GET'])
@login_required
@permission_required('suppliers:page')
def get_supplier(supplier_id):
    return suppliers.get_supplier(supplier_id)


@supplier_bp.route('/suppliers', methods=['POST'])
@login_required
@permission_required('suppliers:create')
def create_supplier():
    return suppliers.create_supplier(request.get_json)


@supplier_bp.route('/suppliers/<int:supplier_id>', methods=['PUT'])
@login_required
@permission_required('suppliers:edit')
def update_supplier(supplier_id):
    return suppliers.update_supplier(request.get_json, supplier_id)


@supplier_bp.route('/suppliers/batch-status', methods=['PUT'])
@login_required
@permission_required('suppliers:edit')
def batch_update_supplier_status():
    return suppliers.batch_update_supplier_status(request.get_json)


@supplier_bp.route('/suppliers/<int:supplier_id>', methods=['DELETE'])
@login_required
@permission_required('suppliers:delete')
def delete_supplier(supplier_id):
    return suppliers.delete_supplier(supplier_id)


@supplier_bp.route('/purchase-orders', methods=['GET'])
@login_required
@permission_required('purchase_orders:page')
def list_purchase_orders():
    return orders.list_purchase_orders(request.args)


@supplier_bp.route('/purchase-orders/<int:order_id>', methods=['GET'])
@login_required
@permission_required('purchase_orders:page')
def get_purchase_order(order_id):
    return orders.get_purchase_order(order_id)


@supplier_bp.route('/purchase-orders', methods=['POST'])
@login_required
@permission_required('purchase_orders:create')
def create_purchase_order():
    return orders.create_purchase_order(request.get_json)


@supplier_bp.route('/purchase-orders/<int:order_id>', methods=['PUT'])
@login_required
@permission_required('purchase_orders:edit')
def update_purchase_order(order_id):
    return orders.update_purchase_order(request.get_json, order_id)


@supplier_bp.route('/purchase-orders/batch-status', methods=['PUT'])
@login_required
@permission_required('purchase_orders:edit')
def batch_update_purchase_order_status():
    return orders.batch_update_purchase_order_status(request.get_json)


@supplier_bp.route('/purchase-orders/<int:order_id>', methods=['DELETE'])
@login_required
@permission_required('purchase_orders:delete')
def delete_purchase_order(order_id):
    return orders.delete_purchase_order(order_id)
