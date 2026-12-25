"""FBA 发货管理入口。"""
from contextlib import closing
from datetime import datetime
from decimal import Decimal

from flask import Blueprint, current_app, jsonify, request

from blueprints.amazon.listing import sync_listings_to_db, _auto_sync_products
from blueprints.user_auth import login_required, permission_required
from services.cron_tasks.execution import resource_guard
from services.inbound import queries
from services.inbound.sync import sync
from services.mysql_service import get_db_connection

amazon_inbound_plans_bp = Blueprint('amazon_inbound_plans', __name__, url_prefix='/api')


def _values(value):
    if isinstance(value, datetime):
        return value.isoformat() + 'Z'
    if isinstance(value, Decimal):
        return int(value) if value == int(value) else float(value)
    if isinstance(value, (list, tuple)):
        return [_values(i) for i in value]
    if isinstance(value, dict):
        return {k: _values(v) for k, v in value.items()}
    return value


def _shop(params):
    shop = int(params.get('shop_id') or 0)
    if shop < 1:
        raise ValueError('请选择店铺')
    return shop


@amazon_inbound_plans_bp.get('/amazon/inbound-plans', defaults={'mode': 'plans'})
@amazon_inbound_plans_bp.get('/amazon/inbound-shipments', defaults={'mode': 'shipments'})
@amazon_inbound_plans_bp.get('/amazon/inbound-skus', defaults={'mode': 'skus'})
@amazon_inbound_plans_bp.get('/amazon/inbound-plan-boxes', defaults={'mode': 'boxes'})
@amazon_inbound_plans_bp.get('/amazon/inbound-shipments/<key>/detail', defaults={'mode': 'shipment'})
@amazon_inbound_plans_bp.get('/amazon/inbound-plans/<key>/detail', defaults={'mode': 'plan'})
@login_required
@permission_required('amazon_inbound_plans:page')
def read_inbound(mode, key=None):
    try:
        shop = _shop(request.args)
        with closing(get_db_connection()) as conn, conn.cursor() as cur:
            if key:
                data = queries.detail(cur, shop, key, mode == 'plan')
            elif mode == 'boxes':
                data = queries.boxes(cur, shop, request.args)
            else:
                data = queries.search(cur, shop, request.args, mode)
        return jsonify(status='success', data=_values(data))
    except ValueError as exc:
        return jsonify(status='error', message=str(exc)), 400


@amazon_inbound_plans_bp.post('/amazon/sync/inbound-shipments')
@amazon_inbound_plans_bp.post('/amazon/sync/inbound-plans/<plan_id>')
@amazon_inbound_plans_bp.post('/amazon/sync/inbound-plans/<plan_id>/boxes')
@amazon_inbound_plans_bp.post('/amazon/sync/inbound-shipments/<shipment_id>/detail')
@login_required
@permission_required('amazon_inbound_plans:sync')
@resource_guard('inbound')
def sync_inbound(plan_id=None, shipment_id=None):
    try:
        shop = _shop(request.get_json() or {})
        if shipment_id:
            with closing(get_db_connection()) as conn, conn.cursor() as cur:
                cur.execute('SELECT inbound_plan_id FROM amazon_inbound_shipments WHERE shop_id=%s AND shipment_id=%s',
                            (shop, shipment_id))
                row = cur.fetchone()
                if not row:
                    raise ValueError('该店铺未找到指定货件')
                plan_id = row['inbound_plan_id']
        result = sync(shop, (sync_listings_to_db, _auto_sync_products), plan_id, limit=2)
        message = f"已更新 {result['updated']} 个计划"
        if result['remaining']:
            message += f"，剩余 {result['remaining']} 个由定时任务继续同步"
        if result['listing_warnings']:
            message += '，部分商品资料待补充'
        if result['errors']:
            message += f"，{len(result['errors'])} 个失败，{result['errors'][0]['error']}"
            return jsonify(status='error', message=message, data=result), 502
        return jsonify(status='success', message=message, data=result)
    except ValueError as exc:
        return jsonify(status='error', message=str(exc)), 400
    except Exception as exc:
        current_app.logger.error('入库同步失败 %s', type(exc).__name__)
        return jsonify(status='error', message='入库同步失败，请核对授权及任务日志'), 502
