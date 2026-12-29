"""库存工作台请求校验、授权及响应。"""
from datetime import date, datetime
from decimal import Decimal
from functools import partial, wraps

from flask import Blueprint, current_app, jsonify, request
from blueprints.user_auth import login_required, permission_required
from services.cron_tasks.execution import resource_guard
from services.permissions.catalog import get_user_permission_codes
from core.database import get_db_connection
from services.inventory import queries, settings, repository, sync
from services.inventory.client import InventoryError

amazon_inventory_bp = Blueprint('amazon_inventory', __name__, url_prefix='/api')


def plain(value):
    if isinstance(value,dict):
        return {k:plain(v) for k,v in value.items()}
    if isinstance(value,(list,tuple)):
        return [plain(v) for v in value]
    if isinstance(value,Decimal):
        return float(value)
    if isinstance(value,(datetime,date)):
        return value.isoformat()
    return value


def endpoint(fn=None, *, all_shops=False, workspace=False):
    if fn is None:
        return partial(endpoint,all_shops=all_shops,workspace=workspace)
    @wraps(fn)
    def run():
        try:
            args = request.args if request.method=='GET' else request.get_json(silent=True)
            if not isinstance(args,dict):
                raise ValueError('请求内容无效')
            shop = args.get('shop_id')
            if workspace and shop=='all' and not args.get('part'):
                sid = None
            elif all_shops and shop in (None,''):
                sid = None
            elif not str(shop).isdigit() or int(shop)<=0:
                raise ValueError('请指定有效店铺')
            else:
                sid = int(shop)
            result = fn(sid,args)
            if isinstance(result,tuple):
                return result
            return jsonify(status='success',data=plain(result))
        except ValueError as exc:
            return jsonify(status='error',message=str(exc)),400
        except repository.Busy as exc:
            return jsonify(status='error',message=str(exc)),409
        except InventoryError as exc:
            return jsonify(status='error',message=str(exc)),502
        except Exception:
            current_app.logger.exception('库存服务异常')
            return jsonify(status='error',message='库存服务异常，请查看服务日志'),500
    return run


@amazon_inventory_bp.get('/amazon/inventory')
@login_required
@permission_required('amazon_inventory:page')
@endpoint(workspace=True)
def amazon_inventory(sid,args):
    codes = get_user_permission_codes(request.current_user['id'])
    if args.get('part')=='shipments' and 'amazon_inbound_plans:page' not in codes:
        return jsonify(status='error',message='没有货件查看权限'),403
    if args.get('part'):
        with repository.session(sid) as (_,cur,a):
            return queries.detail(cur,a,args,'reports:page' in codes)
    with get_db_connection() as conn, conn.cursor() as cur:
        result = queries.overview(cur,repository.account(cur,sid) if sid else None,args)
        result['viewer'] = request.current_user['id']
        return result


@amazon_inventory_bp.get('/reports/inventory-turnover/analysis')
@login_required
@permission_required('reports:page')
@endpoint(all_shops=True)
def inventory_turnover_analysis(sid,args):
    inventory = 'amazon_inventory:page' in get_user_permission_codes(request.current_user['id'])
    if not inventory and args.get('view','turnover')!='turnover':
        return jsonify(status='error',message='补货和库龄分析需要库存查看权限'),403
    with get_db_connection() as conn, conn.cursor() as cur:
        return queries.analysis(cur,sid,args,inventory)


@amazon_inventory_bp.post('/amazon/inventory/policy')
@login_required
@permission_required('amazon_inventory:page')
@permission_required('amazon_inventory:policy')
@endpoint
def save_policy(sid,args):
    if not isinstance(args.get('sku'),str):
        raise ValueError('必须明确指定店铺默认或商品策略')
    return settings.save(sid,args['sku'],args,request.current_user['id'])


@amazon_inventory_bp.post('/amazon/sync/inventory')
@login_required
@permission_required('amazon_inventory:sync')
@resource_guard('inventory')
@endpoint
def sync_amazon_inventory(sid,args):
    return sync.sync(sid,args.get('seller_skus'),args.get('start_date_time'))
