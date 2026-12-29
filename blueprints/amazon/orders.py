"""
Amazon 订单模块（多店铺支持版）
提供订单查询与同步路由，以及底层数据库操作

注意：所有接口必须传入 shop_id，不传直接返回 400
"""
import time

from flask import Blueprint, request, jsonify
from blueprints.user_auth import login_required, permission_required
from services.cron_tasks.execution import resource_guard

from services.shops.scope import _require_shop_id, _require_shop_id_from_body

from services.orders.sync import _sync_orders, _sync_order_items
from services.orders.repository import get_orders_from_db, get_order_detail_from_db, get_order_ids_from_db

amazon_orders_bp = Blueprint('amazon_orders', __name__, url_prefix='/api')


# ==================== 路由（前端调用）====================

@amazon_orders_bp.route('/amazon/orders', methods=['GET'])
@login_required
@permission_required('amazon_orders:page')
def amazon_orders():
    """
    从数据库分页查询订单列表
    查询参数（必填）:
        shop_id            - 店铺ID
    查询参数（可选）:
        order_status       - 按订单状态筛选
        amazon_order_id    - 按订单号精确筛选
         buyer_name         - 按买家姓名模糊筛选
         sku                - 按商品SKU筛选
         purchase_date_from - 下单开始日期
         purchase_date_to   - 下单结束日期
         page               - 页码，默认 1
         page_size          - 每页数量，默认 20
    """
    try:
        shop_id = _require_shop_id(request.args)
        order_status = request.args.get('order_status', '').strip() or None
        amazon_order_id = request.args.get('amazon_order_id', '').strip() or None
        buyer_name = request.args.get('buyer_name', '').strip() or None
        sku = request.args.get('sku', '').strip() or None
        purchase_date_from = request.args.get('purchase_date_from', '').strip() or None
        purchase_date_to = request.args.get('purchase_date_to', '').strip() or None
        page = int(request.args.get('page', 1))
        page_size = int(request.args.get('page_size', 20))

        if page < 1:
            page = 1
        if page_size < 1 or page_size > 500:
            page_size = 20

        result = get_orders_from_db(
            shop_id=shop_id,
            order_status=order_status,
            amazon_order_id=amazon_order_id,
            buyer_name=buyer_name,
            sku=sku,
            purchase_date_from=purchase_date_from,
            purchase_date_to=purchase_date_to,
            page=page,
            page_size=page_size
        )

        return jsonify({
            "status": "success",
            "data": result
        })

    except ValueError as e:
        return jsonify({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Orders DB] 查询异常: {str(e)}")
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_orders_bp.route('/amazon/orders/<order_id>', methods=['GET'])
@login_required
@permission_required('amazon_orders:page')
def amazon_order_detail(order_id):
    """
    从数据库查询单个订单详情（含商品列表）
    查询参数（必填）:
        shop_id  - 店铺ID
    """
    try:
        shop_id = _require_shop_id(request.args)
        result = get_order_detail_from_db(
            shop_id=shop_id,
            order_id=order_id
        )

        if not result:
            return jsonify({"status": "error", "message": "订单不存在"}), 404

        return jsonify({
            "status": "success",
            "data": result
        })

    except ValueError as e:
        return jsonify({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Order Detail DB] 查询异常: {str(e)}")
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_orders_bp.route('/amazon/sync/orders', methods=['POST'])
@login_required
@permission_required('amazon_orders:sync')
@resource_guard('orders')
def sync_amazon_orders():
    """
    手动触发订单数据同步（从 API 写入数据库）
    请求体（必填）:
        shop_id  - 店铺ID
    请求体（可选）:
        created_after      - 创建开始时间
        created_before     - 创建结束时间
        last_updated_after - 最后更新时间
        order_statuses     - 状态列表
        marketplace_ids    - 市场ID列表
    """
    try:
        data = request.get_json() or {}
        shop_id = _require_shop_id_from_body(data)

        from datetime import datetime, timedelta
        default_after = (datetime.utcnow() - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")

        result = _sync_orders(
            shop_id=shop_id,
            created_after=data.get('created_after', default_after),
            created_before=data.get('created_before'),
            last_updated_after=data.get('last_updated_after'),
            order_statuses=data.get('order_statuses'),
            marketplace_ids=data.get('marketplace_ids')
        )

        return jsonify({
            "status": "success",
            "message": f"同步完成，共处理 {result.get('synced_count', 0)} 条订单",
            "data": result
        })

    except ValueError as e:
        return jsonify({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Sync] 订单同步异常: {str(e)}")
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_orders_bp.route('/amazon/sync/orders/<order_id>/items', methods=['POST'])
@login_required
@permission_required('amazon_orders:sync')
@resource_guard('orders')
def sync_amazon_order_items(order_id):
    """
    手动触发指定订单的商品数据同步
    请求体（必填）:
        shop_id  - 店铺ID
    """
    try:
        data = request.get_json() or {}
        shop_id = _require_shop_id_from_body(data)

        result = _sync_order_items(
            shop_id=shop_id,
            order_id=order_id
        )

        return jsonify({
            "status": "success",
            "message": f"同步完成，共处理 {result.get('synced_count', 0)} 条商品",
            "data": result
        })

    except ValueError as e:
        return jsonify({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Sync] 订单商品同步异常: {str(e)}")
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_orders_bp.route('/amazon/sync/orders-all', methods=['POST'])
@login_required
@permission_required('amazon_orders:sync')
@resource_guard('orders')
def sync_amazon_orders_all():
    """
    一键同步订单及其商品数据
    请求体（必填）:
        shop_id  - 店铺ID
    """
    try:
        data = request.get_json() or {}
        shop_id = _require_shop_id_from_body(data)

        from datetime import datetime, timedelta
        default_after = (datetime.utcnow() - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")

        orders_result = _sync_orders(
            shop_id=shop_id,
            created_after=data.get('created_after', default_after),
            created_before=data.get('created_before'),
            order_statuses=data.get('order_statuses'),
            marketplace_ids=data.get('marketplace_ids')
        )

        order_ids = get_order_ids_from_db(
            shop_id=shop_id,
            order_statuses=data.get('order_statuses')
        )

        items_total = 0
        items_errors = []

        for oid in order_ids:
            result = _sync_order_items(shop_id=shop_id, order_id=oid)
            items_total += result.get('synced_count', 0)
            if result.get('error'):
                items_errors.append({"order_id": oid, "error": result['error']})
            time.sleep(0.3)

        return jsonify({
            "status": "success",
            "message": "订单全量同步完成",
            "data": {
                "orders": orders_result,
                "items_synced": items_total,
                "items_errors": items_errors
            }
        })

    except ValueError as e:
        return jsonify({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Amazon Sync] 订单全量同步异常: {str(e)}")
        return jsonify({"status": "error", "message": str(e)}), 500


# ==================== 同步与数据库操作 ====================
