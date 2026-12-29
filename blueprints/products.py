"""
产品管理模块 - 系统产品 CRUD
以 seller_sku 为核心维度维护产品信息
支持 multipart/form-data 图片上传
"""
import os
from flask import Blueprint, request
from dotenv import load_dotenv

from blueprints.user_auth import login_required, permission_required

from services.products import categories
from services.products import catalog
from services.products import media

from services.products.media import PRODUCT_UPLOAD_DIR

products_bp = Blueprint('products', __name__, url_prefix='/api')

# 加载环境变量，拼接完整 URL
load_dotenv(override=True)

os.makedirs(PRODUCT_UPLOAD_DIR, exist_ok=True)


def _is_multipart():
    """判断当前请求是否为 multipart/form-data"""
    ct = request.content_type
    return ct is not None and 'multipart/form-data' in ct


@products_bp.route('/products/upload-image', methods=['POST'])
@login_required
@permission_required('products:upload_image')
def upload_product_image():
    return media.upload_product_image(request.files)


@products_bp.route('/products', methods=['GET'])
@login_required
@permission_required('products:page')
def list_products():
    return catalog.list_products(request.args)


@products_bp.route('/products/<int:product_id>', methods=['GET'])
@login_required
@permission_required('products:page')
def get_product(product_id):
    return catalog.get_product(product_id)


@products_bp.route('/products', methods=['POST'])
@login_required
@permission_required('products:create')
def create_product():
    return catalog.create_product(request.get_json, _is_multipart(), request.form, request.files)


@products_bp.route('/products/<int:product_id>', methods=['PUT'])
@login_required
@permission_required('products:edit')
def update_product(product_id):
    return catalog.update_product(request.get_json, _is_multipart(), request.form, request.files, product_id)


@products_bp.route('/products/<int:product_id>', methods=['DELETE'])
@login_required
@permission_required('products:delete')
def delete_product(product_id):
    return catalog.delete_product(product_id)


@products_bp.route('/products/categories', methods=['GET'])
@login_required
@permission_required('products_categories:page')
def list_product_categories():
    return categories.list_product_categories(request.args)


@products_bp.route('/products/categories/<int:category_id>', methods=['GET'])
@login_required
@permission_required('products_categories:page')
def get_product_category(category_id):
    return categories.get_product_category(category_id)


@products_bp.route('/products/categories', methods=['POST'])
@login_required
@permission_required('products_categories:create')
def create_product_category():
    return categories.create_product_category(request.get_json)


@products_bp.route('/products/categories/<int:category_id>', methods=['PUT'])
@login_required
@permission_required('products_categories:edit')
def update_product_category(category_id):
    return categories.update_product_category(request.get_json, category_id)


@products_bp.route('/products/categories/<int:category_id>', methods=['DELETE'])
@login_required
@permission_required('products_categories:delete')
def delete_product_category(category_id):
    return categories.delete_product_category(category_id)
