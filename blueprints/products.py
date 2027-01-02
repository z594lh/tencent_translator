"""产品档案、销售关联和变更记录。"""
import os
from flask import Blueprint, request
from dotenv import load_dotenv

from blueprints.user_auth import login_required, permission_required

from core.database import transaction
from core.validation import DomainError, positive_id
from services.permissions.catalog import get_user_permission_codes
from services.products import catalog, bindings, repository
from services.products import media
from services.listings.product_sync import preview_fields

from services.products.media import PRODUCT_UPLOAD_DIR

products_bp = Blueprint('products', __name__, url_prefix='/api')

# 加载环境变量，拼接完整 URL
load_dotenv(override=True)

os.makedirs(PRODUCT_UPLOAD_DIR, exist_ok=True)


def _allowed(code):
    return code in get_user_permission_codes(request.current_user['id'])


def _save(pid=None):
    data = request.get_json() if request.is_json else request.form.to_dict()
    if not isinstance(data,dict):
        raise DomainError('请提交产品资料')
    if (request.files or any(k in data for k in ('keep_images','remove_image'))) and not _allowed('products:upload_image'):
        raise DomainError('没有维护图片的权限',403)
    return catalog.save(data,request.files,pid)


@products_bp.route('/products/upload-image', methods=['POST'])
@login_required
@permission_required('products:upload_image')
def upload_product_image():
    return media.upload_product_image(request.files)


@products_bp.route('/products', methods=['GET'])
@login_required
@permission_required('products:page')
def list_products():
    can_listings = _allowed('amazon_listings:page')
    with transaction() as cur:
        return {'status':'success','data':repository.search(cur,request.args,can_listings=can_listings)}


@products_bp.route('/products/<int:product_id>', methods=['GET'])
@login_required
@permission_required('products:page')
def get_product(product_id):
    can_listings = _allowed('amazon_listings:page')
    with transaction() as cur:
        return {'status':'success','data':repository.detail(cur,product_id,can_listings=can_listings)}


@products_bp.route('/products', methods=['POST'])
@login_required
@permission_required('products:create')
def create_product():
    return _save()


@products_bp.route('/products/<int:product_id>', methods=['PUT'])
@login_required
@permission_required('products:edit')
def update_product(product_id):
    return _save(product_id)


@products_bp.route('/products/<int:product_id>', methods=['DELETE'])
@login_required
@permission_required('products:delete')
def delete_product(product_id):
    return catalog.archive(product_id, request.args.get('revision'))


@products_bp.post('/products/<int:product_id>/restore')
@login_required
@permission_required('products:delete')
def restore_product(product_id):
    return catalog.archive(product_id, request.args.get('revision'), restore=True)


@products_bp.post('/products/<int:product_id>/bindings')
@login_required
@permission_required('products:edit')
@permission_required('amazon_listings:page')
def change_bindings(product_id):
    data = request.get_json()
    if not isinstance(data,dict):
        raise DomainError('请提交关联信息')
    if data.get('action')=='release' and not _allowed('products:delete'):
        raise DomainError('没有归档权限',403)
    with transaction(write=True,read_committed=True) as cur:
        bindings.change(cur, product_id, data)
    return {'status':'success'}


@products_bp.post('/products/<int:product_id>/ai-preview')
@login_required
@permission_required('products:page')
@permission_required('products:edit')
@permission_required('amazon_listings:page')
@permission_required('amazon_listings:sync')
def product_ai_preview(product_id):
    data = request.get_json()
    if not isinstance(data,dict):
        raise DomainError('请提交生成范围')
    return preview_fields(product_id,data)


@products_bp.get('/products/<int:product_id>/history')
@login_required
@permission_required('products:page')
def history(product_id):
    page = positive_id(request.args.get('page',1),'页码')
    with transaction() as cur:
        return {'status':'success','data':repository.history(cur,product_id,page)}
