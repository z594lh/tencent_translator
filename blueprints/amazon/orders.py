"""订单 HTTP 边界。跨店仅限读取，刷新必须明确指定单个启用店铺。"""
from datetime import datetime,timedelta
from flask import Blueprint,request,jsonify

from blueprints.user_auth import login_required,permission_required
from core.database import transaction
from services.amazon_finance.accounts import active_account,utc
from services.cron_tasks.execution import resource_guard
from services.orders import query,mapper
from services.orders.sync import synchronize
from services.permissions.catalog import get_user_permission_codes
from services.shops.scope import _require_shop_id_from_body

amazon_orders_bp = Blueprint('amazon_orders', __name__, url_prefix='/api')


@amazon_orders_bp.after_request
def private(response):
    response.headers['Cache-Control'] = 'private, no-store'
    return response


@amazon_orders_bp.get('/amazon/orders')
@amazon_orders_bp.get('/amazon/orders/<order_id>',endpoint='amazon_order_detail')
@login_required
@permission_required('amazon_orders:page')
def amazon_orders(order_id=None):
    codes = get_user_permission_codes(request.current_user['id'])
    if 'business_report' in request.args and 'reports:page' not in codes:
        return jsonify(status='error',message='缺少经营报表查看权限'),403
    try:
        data = query.read(request.args,oid=order_id,finance='shop_finance:view' in codes,
                          can_sync='amazon_orders:sync' in codes)
    except (ValueError,OverflowError,KeyError):
        return jsonify(status='error',message='请检查店铺、日期和筛选范围'),400
    if data is None:
        return jsonify(status='error',message='未找到该店铺的订单'),404
    return jsonify(status='success',data=data)


@amazon_orders_bp.get('/amazon/order-sync-runs')
@login_required
@permission_required('amazon_orders:page')
@permission_required('amazon_orders:sync')
def order_runs():
    return jsonify(status='success',data=query.runs())


@amazon_orders_bp.post('/amazon/sync/orders')
@amazon_orders_bp.post('/amazon/sync/orders-all',endpoint='sync_amazon_orders_all')
@amazon_orders_bp.post('/amazon/sync/orders/<order_id>/items',endpoint='sync_amazon_order_items')
@login_required
@permission_required('amazon_orders:sync')
@resource_guard('orders')
def sync_amazon_orders(order_id=None):
    body = request.get_json(silent=True)
    if not isinstance(body,dict):
        return jsonify(status='error',message='请选择店铺'),400
    try:
        sid = _require_shop_id_from_body(body)
        with transaction() as cur:
            account = active_account(cur,sid)
        if body.get('marketplace_ids') not in (None,[],[account.market]):
            raise ValueError()
        if order_id:
            mapper.identifier(order_id)
            if not query.read({'shop_id':str(sid)},oid=order_id):
                return jsonify(status='error',message='订单不属于该店铺'),404
            opts = dict(mode='single',oid=order_id)
        else:
            cutoff = datetime.utcnow().replace(microsecond=0)-timedelta(minutes=3)
            updated = bool(body.get('last_updated_after'))
            if updated and (body.get('created_after') or body.get('created_before')):
                raise ValueError()
            end = min(utc(body.get('created_before')) or cutoff,cutoff)
            start = utc(body.get('last_updated_after') or body.get('created_after')) or end-timedelta(days=7)
            if start>=end or end-start>timedelta(days=31):
                raise ValueError()
            statuses = {v:k for k,v in mapper.STATES.items()}
            opts = dict(mode='updated' if updated else 'created',since=start,until=end,
                        statuses=[statuses[x] for x in body.get('order_statuses') or []])
    except (ValueError,TypeError,AttributeError,KeyError,OverflowError):
        return jsonify(status='error',message='请检查店铺、站点和日期范围，单次最多31天'),400
    result = synchronize(account,**opts)
    state = result['state']
    if state=='busy':
        return jsonify(status='error',message='该店铺已有订单同步任务'),409
    messages = dict(success='同步完成',unchanged='检查完成，暂无变化',
                    partial='部分数据未完成，请查看同步记录和异常中心',failed='订单同步失败，请查看异常中心')
    return jsonify(status='success' if state in ('success','unchanged') else 'error',
                   message=messages[state],data=result)
