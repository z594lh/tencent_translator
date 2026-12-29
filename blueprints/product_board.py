"""
选品看板模块
同 ASIN 可多次导入，每次一行记录导入时间，列表按 ASIN 去重展示最新一条。
趋势查看同一 ASIN 所有历史记录。
"""
from flask import Blueprint, request
from blueprints.user_auth import login_required, permission_required
from dotenv import load_dotenv
import os

load_dotenv(override=True)

from services.products import board

from services.products.spreadsheet import IMAGE_DIR

product_board_bp = Blueprint('product_board', __name__, url_prefix='/api')

os.makedirs(IMAGE_DIR, exist_ok=True)


# ==================== 导入 ====================


# ==================== 列表（按 ASIN 去重，展示最新一条） ====================


# ==================== 趋势（同一 ASIN 所有导入记录） ====================


# ==================== 详情 ====================


# ==================== 删除 ====================


# ==================== 是否上架 ====================


# ==================== 统计 ====================


# ==================== 导出 ====================


@product_board_bp.route('/product-board/import', methods=['POST'])
@login_required
@permission_required('product_board:import')
def import_product_board():
    return board.import_product_board(request.get_json, request.files)


@product_board_bp.route('/product-board', methods=['GET'])
@login_required
@permission_required('product_board:page')
def list_product_board():
    return board.list_product_board(request.args)


@product_board_bp.route('/product-board/trend', methods=['GET'])
@login_required
@permission_required('product_board:page')
def product_board_trend():
    return board.product_board_trend(request.args)


@product_board_bp.route('/product-board/<int:product_id>', methods=['GET'])
@login_required
@permission_required('product_board:page')
def get_product_board_detail(product_id):
    return board.get_product_board_detail(product_id)


@product_board_bp.route('/product-board/<int:product_id>', methods=['DELETE'])
@login_required
@permission_required('product_board:delete')
def delete_product_board(product_id):
    return board.delete_product_board(product_id)


@product_board_bp.route('/product-board/batch-delete', methods=['POST'])
@login_required
@permission_required('product_board:batch_delete')
def batch_delete_product_board():
    return board.batch_delete_product_board(request.get_json)


@product_board_bp.route('/product-board/toggle-listed', methods=['POST'])
@login_required
@permission_required('product_board:toggle_listed')
def toggle_listed():
    return board.toggle_listed(request.get_json)


@product_board_bp.route('/product-board/stats', methods=['GET'])
@login_required
@permission_required('product_board:page')
def product_board_stats():
    return board.product_board_stats()


@product_board_bp.route('/product-board/export', methods=['GET'])
@login_required
@permission_required('product_board:export')
def export_product_board():
    return board.export_product_board(request.args)
