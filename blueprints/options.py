"""
下拉选项模块 — 所有前端 el-select 下拉框接口统一入口

路由一览:
  GET  /api/options/shops                     店铺列表
  GET  /api/options/suppliers                 供应商列表
  GET  /api/options/products                  产品列表
  GET  /api/options/products/categories        产品分类列表
  GET  /api/options/logistics-providers       货代列表
  GET  /api/options/users                     用户列表
  GET  /api/options/amazon/warehouses         FBA 仓库列表（?shop_id=）
  GET  /api/options/amazon/shipments          FBA 货件列表
  GET  /api/options/amazon/inbound-plans      亚马逊入仓计划列表
  GET  /api/options/product-board/filters     备货看板筛选选项
  GET  /api/options/advertising/campaigns     广告活动下拉（?shop_id=）
  GET  /api/options/advertising/ad-groups     广告组下拉（?shop_id=&campaign_id=）
  GET  /api/options/advertising/asins         推广ASIN下拉（?shop_id=&campaign_id=）
  GET  /api/options/amazon/listings/<sku>/variants  同父体变体列表（?shop_id=）

注意：响应统一为 {status, data: [...]}，无分页，字段名与原端点一致。
"""
from flask import Blueprint, request, jsonify
from services.permissions.catalog import get_user_permission_codes
from blueprints.user_auth import login_required

from services.advertising import product_options
from services.storage_fees import options as storage_fees_options
from services.accounting import options as accounting_options
from services.listings import options as listings_options
from services.advertising import options as advertising_options
from services.products import options as products_options
from services.inbound import options as inbound_options
from services.procurement import options as procurement_options
from services.shops import options as shops_options

options_bp = Blueprint('options', __name__, url_prefix='/api/options')


# 选项由多个业务共用，按实际使用页面取并集，新增接口默认不开放。
_OPTION_PAGES = {
    'option_shops': {'shops:page', 'amazon_orders:page', 'amazon_listings:page', 'amazon_inventory:page',
                     'amazon_inbound_plans:page', 'amazon_invoice_export:export', 'reports:page',
                     'reports_advertising:page', 'pricing:calculate', 'fba_tools:generate'},
    'option_suppliers': {'suppliers:page', 'purchase_orders:page'},
    'option_products': {'products:page', 'amazon_orders:page', 'fba_tools:generate', 'pricing:calculate',
                        'purchase_orders:page'},
    'option_product_categories': {'products:page', 'products_categories:page'},
    'option_logistics_providers': {'logistics_providers:page', 'logistics_waybills:page',
                                   'amazon_inbound_plans:page', 'amazon_invoice_export:export', 'fba_tools:generate'},
    'option_users': {'transactions:page', 'system:user_manage'},
    'option_amazon_warehouses': {'amazon_inbound_plans:page', 'amazon_shipments:warehouses'},
    'option_amazon_shipments': {'logistics_waybills:page', 'amazon_inbound_plans:page'},
    'option_amazon_inbound_plans': {'amazon_inbound_plans:page', 'amazon_invoice_export:export', 'fba_tools:generate'},
    'option_product_board_filters': {'product_board:page'},
    'option_ad_campaigns': {'reports_advertising:page'},
    'option_ad_groups': {'reports_advertising:page'},
    'option_ad_asins': {'reports_advertising:page'},
    'option_ad_products': {'reports_advertising:page'},
    'option_amazon_listing_variants': {'amazon_listings:page'},
    'option_transaction_categories': {'transactions:page'},
    'option_fba_storage_fee_filters': {'reports:page'},
}


@options_bp.before_request
def authorize_options():
    if request.method != 'OPTIONS':
        return _check_options()


@login_required
def _check_options():
    allowed = _OPTION_PAGES.get(request.endpoint.rsplit('.', 1)[-1], set())
    if allowed.isdisjoint(get_user_permission_codes(request.current_user['id'])):
        return jsonify(status='error', message='无权读取此类选项'), 403


@options_bp.after_request
def private_options(response):
    response.headers['Cache-Control'] = 'private, no-store'
    return response


# ============================================================
# 店铺 — 旧端点 GET /api/shops
# ============================================================


# ============================================================
# 供应商 — 旧端点 GET /api/suppliers
# ============================================================


# ============================================================
# 产品 — 旧端点 GET /api/products
# ============================================================


# ============================================================
# 产品分类 — 旧端点 GET /api/products/categories
# ============================================================


# ============================================================
# 货代 — 旧端点 GET /api/logistics-providers
# ============================================================


# ============================================================
# 用户 — 旧端点 GET /api/expenses/users
# ============================================================


# ============================================================
# FBA 仓库 — 旧端点 GET /api/amazon/warehouses
# ============================================================


# ============================================================
# FBA 可绑定货件 — 旧端点 GET /api/logistics-waybills/available-shipments
# ============================================================


# ============================================================
# 入仓计划 — 旧端点 GET /api/amazon/inbound-plans
# ============================================================


# ============================================================
# 备货看板筛选 — 旧端点 GET /api/product-board/filters
# ============================================================


# ============================================================
# 广告活动下拉 — GET /api/options/advertising/campaigns
# ============================================================


# ============================================================
# 广告组下拉 — GET /api/options/advertising/ad-groups
# ============================================================


# ============================================================
# 推广ASIN下拉 — GET /api/options/advertising/asins
# ============================================================


# ============================================================
# ============================================================
# Amazon Listing 同父体变体 — GET /api/options/amazon/listings/<sku>/variants
# ============================================================


# ============================================================
# 交易分类下拉 — GET /api/options/transactions/categories
# ============================================================


# ============================================================
# FBA 月度仓储费筛选下拉 — GET /api/options/reports/fba-storage-fees/filters
# ============================================================


# ============================================================
# 广告商品下拉 — GET /api/options/advertising/products
# ============================================================


@options_bp.route('/shops', methods=['GET'])
def option_shops():
    return shops_options.option_shops()


@options_bp.route('/suppliers', methods=['GET'])
def option_suppliers():
    return procurement_options.option_suppliers()


@options_bp.route('/products', methods=['GET'])
def option_products():
    return procurement_options.option_products()


@options_bp.route('/products/categories', methods=['GET'])
def option_product_categories():
    return procurement_options.option_product_categories()


@options_bp.route('/logistics-providers', methods=['GET'])
def option_logistics_providers():
    return procurement_options.option_logistics_providers()


@options_bp.route('/users', methods=['GET'])
def option_users():
    return procurement_options.option_users()


@options_bp.route('/amazon/warehouses', methods=['GET'])
def option_amazon_warehouses():
    return inbound_options.option_amazon_warehouses(request.args)


@options_bp.route('/amazon/shipments', methods=['GET'])
def option_amazon_shipments():
    return inbound_options.option_amazon_shipments()


@options_bp.route('/amazon/inbound-plans', methods=['GET'])
def option_amazon_inbound_plans():
    return inbound_options.option_amazon_inbound_plans(request.args)


@options_bp.route('/product-board/filters', methods=['GET'])
def option_product_board_filters():
    return products_options.option_product_board_filters()


@options_bp.route('/advertising/campaigns', methods=['GET'])
def option_ad_campaigns():
    return advertising_options.option_ad_campaigns(request.args)


@options_bp.route('/advertising/ad-groups', methods=['GET'])
def option_ad_groups():
    return advertising_options.option_ad_groups(request.args)


@options_bp.route('/advertising/asins', methods=['GET'])
def option_ad_asins():
    return advertising_options.option_ad_asins(request.args)


@options_bp.route('/amazon/listings/<sku>/variants', methods=['GET'])
def option_amazon_listing_variants(sku):
    return listings_options.option_amazon_listing_variants(request.args, sku)


@options_bp.route('/transactions/categories', methods=['GET'])
def option_transaction_categories():
    return accounting_options.option_transaction_categories(request.args)


@options_bp.route('/reports/fba-storage-fees/filters', methods=['GET'])
def option_fba_storage_fee_filters():
    return storage_fees_options.option_fba_storage_fee_filters(request.args)


@options_bp.route('/advertising/products', methods=['GET'])
def option_ad_products():
    return product_options.option_ad_products(request.args)
