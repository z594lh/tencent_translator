"""
收支记账模块 — 交易记录管理（增删改查、报销状态切换、发票上传、统计汇总）

数据模型:
  transactions 表: id, transaction_type, user_id, date, category, source_type, source_no,
    amount, remark, has_invoice, invoice_image, account_type, reimbursed, created_by, updated_by
  transaction_categories 表: id, code, name, type, color, sort_order, is_active

路由一览:
  GET     /api/options/transactions/categories    下拉框分类列表（在 options.py）
  GET     /api/transactions/list                  分页查询列表
  GET     /api/transactions/summary               统计汇总
  POST    /api/transactions/add                   新增记录
  PUT     /api/transactions/<id>                  编辑记录
  PATCH   /api/transactions/<id>/reimburse        切换报销状态
  DELETE  /api/transactions/<id>                  删除记录
  GET     /api/transactions/<id>/logs             操作日志
  POST    /api/transactions/upload-invoice        上传发票图片
  GET     /api/transactions/categories            管理页分类列表（可分页）
  POST    /api/transactions/categories            新增分类
  PUT     /api/transactions/categories/<id>       更新分类
  DELETE  /api/transactions/categories/<id>       删除分类
"""
# ============================================================
# 导入
# ============================================================
from flask import Blueprint, request
import os
from dotenv import load_dotenv

from blueprints.user_auth import login_required, permission_required

from services.accounting import categories
from services.accounting import transactions
from services.accounting import attachments

from services.accounting.attachments import INVOICE_UPLOAD_DIR

transactions_bp = Blueprint('transactions', __name__, url_prefix='/api')

# ============================================================
# 配置 & 常量
# ============================================================
load_dotenv(override=True)

os.makedirs(INVOICE_UPLOAD_DIR, exist_ok=True)


# ============================================================
# ============================================================
# 路由: 交易记录
# ============================================================
# ============================================================


# ============================================================
# ============================================================
# 路由: 分类管理（CRUD）
# ============================================================
# ============================================================


@transactions_bp.route('/transactions/upload-invoice', methods=['POST'])
@login_required
@permission_required('transactions:upload_invoice')
def upload_invoice_image():
    return attachments.upload_invoice_image(request.files)


@transactions_bp.route('/transactions/list', methods=['GET'])
@login_required
@permission_required('transactions:page')
def get_transaction_list():
    return transactions.get_transaction_list(request.args)


@transactions_bp.route('/transactions/add', methods=['POST'])
@login_required
@permission_required('transactions:create')
def create_transaction():
    return transactions.create_transaction(request.get_json, request.current_user)


@transactions_bp.route('/transactions/<int:id>', methods=['PUT'])
@login_required
@permission_required('transactions:edit')
def update_transaction(id):
    return transactions.update_transaction(request.get_json, request.current_user, id)


@transactions_bp.route('/transactions/<int:id>/reimburse', methods=['PATCH'])
@login_required
@permission_required('transactions:reimburse')
def toggle_reimburse_status(id):
    return transactions.toggle_reimburse_status(request.current_user, id)


@transactions_bp.route('/transactions/<int:id>', methods=['DELETE'])
@login_required
@permission_required('transactions:delete')
def delete_transaction(id):
    return transactions.delete_transaction(request.current_user, id)


@transactions_bp.route('/transactions/<int:id>/logs', methods=['GET'])
@login_required
@permission_required('transactions:page')
def get_transaction_logs(id):
    return transactions.get_transaction_logs(id)


@transactions_bp.route('/transactions/summary', methods=['GET'])
@login_required
@permission_required('transactions:page')
def get_transaction_summary():
    return transactions.get_transaction_summary(request.args)


@transactions_bp.route('/transactions/categories', methods=['GET'])
@login_required
@permission_required('transactions:page')
def get_categories():
    return categories.get_categories(request.args)


@transactions_bp.route('/transactions/categories/<int:id>', methods=['GET'])
@login_required
@permission_required('transactions:page')
def get_category_detail(id):
    return categories.get_category_detail(id)


@transactions_bp.route('/transactions/categories', methods=['POST'])
@login_required
@permission_required('transactions:create')
def create_category():
    return categories.create_category(request.get_json)


@transactions_bp.route('/transactions/categories/<int:id>', methods=['PUT'])
@login_required
@permission_required('transactions:edit')
def update_category(id):
    return categories.update_category(request.get_json, id)


@transactions_bp.route('/transactions/categories/<int:id>', methods=['DELETE'])
@login_required
@permission_required('transactions:delete')
def delete_category(id):
    return categories.delete_category(id)
