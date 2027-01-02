"""
店铺管理模块
提供店铺的增删改查、设置默认等接口
"""
from flask import Blueprint, request
from blueprints.user_auth import login_required, permission_required

from core.validation import DomainError
from services.permissions.catalog import has_permission
from services.shops import management, applications, customs

shops_bp = Blueprint('shops', __name__, url_prefix='/api')


@shops_bp.errorhandler(DomainError)
def invalid(exc):
    return dict(status='error', message=str(exc)), exc.status


@shops_bp.after_request
def no_cache(response):
    response.headers['Cache-Control'] = 'private, no-store'
    return response


@shops_bp.route('/shops', methods=['GET'])
@login_required
@permission_required('shops:page')
def list_shops():
    return dict(status='success', data=management.list_shops())


@shops_bp.route('/shops/all', methods=['GET'])
@login_required
@permission_required('shops:page')
def list_all_shops():
    can_create = has_permission(request.current_user['id'], 'shops:create')
    manage_apps = has_permission(request.current_user['id'], 'shops:credentials')
    return dict(status='success', **management.overview(can_create, manage_apps))


@shops_bp.route('/shops/<int:shop_id>', methods=['GET'])
@login_required
@permission_required('shops:page')
def get_shop(shop_id):
    return dict(status='success', data=management.get_shop(shop_id))


@shops_bp.get('/shops/applications')
@login_required
@permission_required('shops:page')
@permission_required('shops:credentials')
def list_applications():
    return dict(status='success', data=applications.listing())


@shops_bp.post('/shops/applications')
@shops_bp.put('/shops/applications/<int:group_id>')
@login_required
@permission_required('shops:page')
@permission_required('shops:credentials')
def save_application(group_id=None):
    result = applications.save(request.get_json(silent=True), request.current_user['id'], group_id)
    return dict(status='success', data=result)


@shops_bp.route('/shops', methods=['POST'])
@login_required
@permission_required('shops:create')
def create_shop():
    result = management.save(request.get_json(silent=True), request.current_user['id'])
    return dict(status='success', message='创建成功', data=result)


@shops_bp.route('/shops/<int:shop_id>', methods=['PUT'])
@login_required
@permission_required('shops:edit')
def update_shop(shop_id):
    result = management.save(request.get_json(silent=True), request.current_user['id'], shop_id)
    return dict(status='success', message='更新成功', data=result)


@shops_bp.post('/shops/<int:shop_id>/check-sp')
@login_required
@permission_required('shops:edit')
def check_sp(shop_id):
    result = management.save(None, request.current_user['id'], shop_id, check_only=True)
    return dict(status='success', message='已确认能够读取该卖家站点的 Listing', data=result)


@shops_bp.route('/shops/<int:shop_id>', methods=['DELETE'])
@login_required
@permission_required('shops:delete')
def delete_shop(shop_id):
    management.change_state(shop_id, request.current_user['id'], make_default=False)
    return dict(status='success', message='已停用店铺')


@shops_bp.route('/shops/<int:shop_id>/set-default', methods=['POST'])
@login_required
@permission_required('shops:set_default')
def set_default_shop(shop_id):
    management.change_state(shop_id, request.current_user['id'], make_default=True)
    return dict(status='success', message='已设置默认店铺')


@shops_bp.get('/shops/<int:shop_id>/customs')
@login_required
@permission_required('shops:page')
@permission_required('shops:customs')
def customs_profiles(shop_id):
    return dict(status='success',data=customs.profiles(shop_id))


@shops_bp.post('/shops/<int:shop_id>/customs')
@shops_bp.put('/shops/<int:shop_id>/customs/<int:pid>')
@login_required
@permission_required('shops:page')
@permission_required('shops:customs')
def save_customs(shop_id,pid=None):
    customs.save(shop_id,request.get_json(),pid)
    return dict(status='success')


@shops_bp.get('/shops/<int:shop_id>/customs-options')
@login_required
@permission_required('amazon_invoice_export:export')
def customs_options(shop_id):
    return dict(status='success',data=customs.profiles(shop_id,choices=True))
