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
from services.inbound.shipping import VALID, UNAMBIGUOUS
from services.mysql_service import get_db_connection
from services.permissions_service import get_user_permission_codes
from blueprints.user_auth import login_required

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


def _get_conn():
    return get_db_connection()


# ============================================================
# 店铺 — 旧端点 GET /api/shops
# ============================================================

@options_bp.route('/shops', methods=['GET'])
def option_shops():
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, shop_name FROM amazon_shops WHERE status = 1 ORDER BY shop_name")
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 供应商 — 旧端点 GET /api/suppliers
# ============================================================

@options_bp.route('/suppliers', methods=['GET'])
def option_suppliers():
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, name,remark FROM suppliers WHERE status = 1 ORDER BY name")
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 产品 — 旧端点 GET /api/products
# ============================================================

@options_bp.route('/products', methods=['GET'])
def option_products():
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT id, fnsku,declare_name_en,model,seller_sku, COALESCE(product_name, declare_name_cn, '') as product_name
                    FROM products WHERE status = 1
                    ORDER BY created_at desc
                """)
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 产品分类 — 旧端点 GET /api/products/categories
# ============================================================

@options_bp.route('/products/categories', methods=['GET'])
def option_product_categories():
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, category_cn FROM category_commission_rates ORDER BY category_cn")
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 货代 — 旧端点 GET /api/logistics-providers
# ============================================================

@options_bp.route('/logistics-providers', methods=['GET'])
def option_logistics_providers():
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, name FROM logistics_providers WHERE status = 1 ORDER BY created_at DESC")
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 用户 — 旧端点 GET /api/expenses/users
# ============================================================

@options_bp.route('/users', methods=['GET'])
def option_users():
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, username, nickname FROM users WHERE status = 1 ORDER BY created_at desc")
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# FBA 仓库 — 旧端点 GET /api/amazon/warehouses
# ============================================================

@options_bp.route('/amazon/warehouses', methods=['GET'])
def option_amazon_warehouses():
    try:
        shop_id = request.args.get('shop_id', '').strip()
        if not shop_id:
            return jsonify({"status": "error", "message": "请提供 shop_id"}), 400

        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT warehouse_id FROM fba_warehouses
                    WHERE shop_id = %s ORDER BY sync_time DESC
                """, (shop_id,))
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# FBA 可绑定货件 — 旧端点 GET /api/logistics-waybills/available-shipments
# ============================================================

@options_bp.route('/amazon/shipments', methods=['GET'])
def option_amazon_shipments():
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT s.shop_id,s.shipment_confirmation_id shipment_id,s.inbound_plan_id,
                           s.name shipment_name,s.status shipment_status,
                           s.destination_warehouse_id destination_fulfillment_center_id
                    FROM amazon_inbound_shipments s JOIN amazon_inbound_plans p USING(shop_id,inbound_plan_id)
                    WHERE {VALID} AND {UNAMBIGUOUS}
                    ORDER BY p.created_at DESC,s.shipment_confirmation_id
                """)
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 入仓计划 — 旧端点 GET /api/amazon/inbound-plans
# ============================================================

@options_bp.route('/amazon/inbound-plans', methods=['GET'])
def option_amazon_inbound_plans():
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"""
                    SELECT p.shop_id,p.inbound_plan_id,p.name
                    FROM amazon_inbound_plans p
                    WHERE p.shop_id=%s AND EXISTS (
                        SELECT 1 FROM amazon_inbound_shipments s
                        WHERE s.shop_id=p.shop_id AND s.inbound_plan_id=p.inbound_plan_id AND {VALID})
                    ORDER BY p.created_at DESC,p.inbound_plan_id
                """, (request.args.get("shop_id", type=int),))
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 备货看板筛选 — 旧端点 GET /api/product-board/filters
# ============================================================

@options_bp.route('/product-board/filters', methods=['GET'])
def option_product_board_filters():
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT DISTINCT amazon_status FROM product_board
                    WHERE amazon_status IS NOT NULL AND amazon_status != ''
                    ORDER BY amazon_status
                """)
                rows = [r['amazon_status'] for r in cursor.fetchall()]
                return jsonify({"status": "success", "data": {"amazon_statuses": rows}})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 广告活动下拉 — GET /api/options/advertising/campaigns
# ============================================================

@options_bp.route('/advertising/campaigns', methods=['GET'])
def option_ad_campaigns():
    """广告活动下拉：从原始数据去重 campaign_id + campaign_name"""
    try:
        shop_id = request.args.get('shop_id', '').strip()
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                if shop_id:
                    cursor.execute("""
                        SELECT DISTINCT campaign_id, MAX(campaign_name) AS campaign_name
                        FROM amazon_ads_raw_reports
                        WHERE shop_id = %s AND campaign_id != ''
                        GROUP BY campaign_id
                        ORDER BY campaign_name
                    """, (shop_id,))
                else:
                    cursor.execute("""
                        SELECT DISTINCT campaign_id, MAX(campaign_name) AS campaign_name
                        FROM amazon_ads_raw_reports
                        WHERE campaign_id != ''
                        GROUP BY campaign_id
                        ORDER BY campaign_name
                    """)
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 广告组下拉 — GET /api/options/advertising/ad-groups
# ============================================================

@options_bp.route('/advertising/ad-groups', methods=['GET'])
def option_ad_groups():
    """广告组下拉：按 campaign_id 联动筛选"""
    try:
        shop_id = request.args.get('shop_id', '').strip()
        campaign_id = request.args.get('campaign_id', '').strip()
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                where = ["ad_group_id != ''"]
                params = []
                if shop_id:
                    where.append("shop_id = %s")
                    params.append(shop_id)
                if campaign_id:
                    where.append("campaign_id = %s")
                    params.append(campaign_id)
                where_sql = "WHERE " + " AND ".join(where)
                cursor.execute(f"""
                    SELECT DISTINCT ad_group_id, MAX(ad_group_name) AS ad_group_name
                    FROM amazon_ads_raw_reports
                    {where_sql}
                    GROUP BY ad_group_id
                    ORDER BY ad_group_name
                """, params)
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 推广ASIN下拉 — GET /api/options/advertising/asins
# ============================================================

@options_bp.route('/advertising/asins', methods=['GET'])
def option_ad_asins():
    """推广ASIN下拉：按 campaign_id 联动筛选"""
    try:
        shop_id = request.args.get('shop_id', '').strip()
        campaign_id = request.args.get('campaign_id', '').strip()
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                where = ["advertised_asin != ''"]
                params = []
                if shop_id:
                    where.append("shop_id = %s")
                    params.append(shop_id)
                if campaign_id:
                    where.append("campaign_id = %s")
                    params.append(campaign_id)
                where_sql = "WHERE " + " AND ".join(where)
                cursor.execute(f"""
                    SELECT DISTINCT advertised_asin AS asin,
                           MAX(advertised_sku) AS sku
                    FROM amazon_ads_raw_reports
                    {where_sql}
                     GROUP BY advertised_asin
                     ORDER BY advertised_asin
                 """, params)
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# ============================================================
# Amazon Listing 同父体变体 — GET /api/options/amazon/listings/<sku>/variants
# ============================================================

@options_bp.route('/amazon/listings/<sku>/variants', methods=['GET'])
def option_amazon_listing_variants(sku):
    """
    获取与指定 SKU 同父体下的其他子体（排除自身）
    查询参数（必填）:
        shop_id  - 店铺ID
    """
    try:
        shop_id = request.args.get('shop_id', '').strip()
        if not shop_id:
            return jsonify({"status": "error", "message": "请提供 shop_id"}), 400

        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT parent_sku, parentage_level
                    FROM amazon_listings
                    WHERE shop_id = %s AND sku = %s AND is_deleted = 0
                """, (shop_id, sku))
                row = cursor.fetchone()

                if not row:
                    return jsonify({"status": "error", "message": f"Listing {sku} 不存在"}), 404

                parent_sku = (row.get('parent_sku') or '').strip()
                if not parent_sku:
                    return jsonify({
                        "status": "success",
                        "data": {"parent_sku": "", "variants": []}
                    })

                cursor.execute("""
                    SELECT l.sku, l.item_name, l.asin, l.parent_sku, l.marketplace_id, l.status, l.parentage_level,
                           COALESCE(p.product_name, '') AS product_name
                    FROM amazon_listings l
                    LEFT JOIN products p ON p.seller_sku COLLATE utf8mb4_unicode_ci = l.sku AND p.status = 1
                    WHERE l.shop_id = %s AND l.parent_sku = %s AND l.sku != %s AND l.is_deleted = 0
                    ORDER BY l.sku ASC
                """, (shop_id, parent_sku, sku))
                variants = cursor.fetchall()

                return jsonify({
                    "status": "success",
                    "data": {
                        "parent_sku": parent_sku,
                        "variants": variants
                    }
                })
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# 交易分类下拉 — GET /api/options/transactions/categories
# ============================================================

@options_bp.route('/transactions/categories', methods=['GET'])
def option_transaction_categories():
    """交易分类下拉框，支持 ?type=expense/income/adjustment 筛选"""
    try:
        cat_type = request.args.get('type', '').strip()
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                if cat_type:
                    cursor.execute("""
                        SELECT id, code, name, type, color, sort_order, is_active
                        FROM transaction_categories
                        WHERE is_active = 1 AND type IN (%s, 'all')
                        ORDER BY sort_order ASC, id ASC
                    """, (cat_type,))
                else:
                    cursor.execute("""
                        SELECT id, code, name, type, color, sort_order, is_active
                        FROM transaction_categories
                        WHERE is_active = 1
                        ORDER BY sort_order ASC, id ASC
                    """)
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ============================================================
# FBA 月度仓储费筛选下拉 — GET /api/options/reports/fba-storage-fees/filters
# ============================================================

@options_bp.route('/reports/fba-storage-fees/filters', methods=['GET'])
def option_fba_storage_fee_filters():
    """仓储费页面的动态筛选选项：计费月 / 国家 / 仓库 / 尺寸段"""
    shop_id = request.args.get('shop_id', '').strip()
    if not shop_id:
        return jsonify({"status": "error", "message": "请提供 shop_id"}), 400
    try:
        shop_id = int(shop_id)
    except ValueError:
        return jsonify({"status": "error", "message": "shop_id 必须是整数"}), 400

    conn = _get_conn()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT DISTINCT month_of_charge AS v
                FROM amazon_fba_storage_fees
                WHERE shop_id = %s AND month_of_charge IS NOT NULL AND month_of_charge != ''
                ORDER BY month_of_charge DESC
            """, (shop_id,))
            months = [r['v'] for r in cursor.fetchall()]

            cursor.execute("""
                SELECT DISTINCT country_code AS v
                FROM amazon_fba_storage_fees
                WHERE shop_id = %s AND country_code IS NOT NULL AND country_code != ''
                ORDER BY country_code ASC
            """, (shop_id,))
            country_codes = [r['v'] for r in cursor.fetchall()]

            cursor.execute("""
                SELECT DISTINCT fulfillment_center AS v
                FROM amazon_fba_storage_fees
                WHERE shop_id = %s AND fulfillment_center IS NOT NULL AND fulfillment_center != ''
                ORDER BY fulfillment_center ASC
            """, (shop_id,))
            fulfillment_centers = [r['v'] for r in cursor.fetchall()]

            cursor.execute("""
                SELECT DISTINCT product_size_tier AS v
                FROM amazon_fba_storage_fees
                WHERE shop_id = %s AND product_size_tier IS NOT NULL AND product_size_tier != ''
                ORDER BY product_size_tier ASC
            """, (shop_id,))
            product_size_tiers = [r['v'] for r in cursor.fetchall()]

        return jsonify({
            "status": "success",
            "data": {
                "months": months,
                "country_codes": country_codes,
                "fulfillment_centers": fulfillment_centers,
                "product_size_tiers": product_size_tiers,
            }
        })
    finally:
        conn.close()


# ============================================================
# 广告商品下拉 — GET /api/options/advertising/products
# ============================================================

@options_bp.route('/advertising/products', methods=['GET'])
def option_ad_products():
    """广告商品下拉：支持 campaign_id / ad_group_id 联动筛选"""
    try:
        shop_id = request.args.get('shop_id', '').strip()
        campaign_id = request.args.get('campaign_id', '').strip()
        ad_group_id = request.args.get('ad_group_id', '').strip()
        conn = _get_conn()
        try:
            with conn.cursor() as cursor:
                where = ["advertised_asin != ''"]
                params = []
                if shop_id:
                    where.append("shop_id = %s"); params.append(shop_id)
                if campaign_id:
                    where.append("campaign_id = %s"); params.append(campaign_id)
                if ad_group_id:
                    where.append("ad_group_id = %s"); params.append(ad_group_id)
                where_sql = "WHERE " + " AND ".join(where)
                cursor.execute(f"""
                    SELECT DISTINCT r.advertised_asin AS asin,
                           MAX(r.advertised_sku) AS sku,
                           MAX(p.product_name) AS product_name
                    FROM amazon_ads_raw_reports r
                    LEFT JOIN products p ON p.seller_sku = r.advertised_sku AND p.status = 1
                    {where_sql}
                    GROUP BY r.advertised_asin
                    ORDER BY r.advertised_asin
                """, params)
                return jsonify({"status": "success", "data": cursor.fetchall()})
        finally:
            conn.close()
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500
