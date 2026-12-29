"""
店铺管理模块
提供店铺的增删改查、设置默认等接口
"""
from flask import Blueprint, request
from blueprints.user_auth import login_required, permission_required

from services.shops import management

shops_bp = Blueprint('shops', __name__, url_prefix='/api')


@shops_bp.route('/shops', methods=['GET'])
@login_required
@permission_required('shops:page')
def list_shops():
    return management.list_shops()


@shops_bp.route('/shops/all', methods=['GET'])
@login_required
@permission_required('shops:page')
def list_all_shops():
    return management.list_all_shops()


@shops_bp.route('/shops/<int:shop_id>', methods=['GET'])
@login_required
@permission_required('shops:page')
def get_shop(shop_id):
    return management.get_shop(shop_id)


@shops_bp.route('/shops', methods=['POST'])
@login_required
@permission_required('shops:create')
def create_shop():
    return management.create_shop(request.get_json, request.current_user)


@shops_bp.route('/shops/<int:shop_id>', methods=['PUT'])
@login_required
@permission_required('shops:edit')
def update_shop(shop_id):
    return management.update_shop(request.get_json, request.current_user, shop_id)


@shops_bp.route('/shops/<int:shop_id>', methods=['DELETE'])
@login_required
@permission_required('shops:delete')
def delete_shop(shop_id):
    return management.delete_shop(shop_id)


@shops_bp.route('/shops/<int:shop_id>/set-default', methods=['POST'])
@login_required
@permission_required('shops:set_default')
def set_default_shop(shop_id):
    return management.set_default_shop(shop_id)
