"""订单财务接口。流水、订单费用和补采由统一财务服务处理。"""
from contextlib import closing

from flask import Blueprint, request, jsonify
from blueprints.user_auth import login_required, permission_required
from services.amazon_finance.accounts import FinanceBusy
from services.amazon_finance.manual import sync_orders
from services.amazon_finance.orders.repository import list_transactions
from services.mysql_service import get_db_connection
from services.cron_tasks.execution import resource_guard
from services.fba_storage_fee_service import sync_storage_fees, sync_all_storage_fees

amazon_finances_bp = Blueprint('amazon_finances', __name__, url_prefix='/api')


def _read(order_id=None):
    try:
        shop_id = int(request.args.get('shop_id', ''))
        options = {} if order_id else dict(
            transaction_type=request.args.get('transaction_type', '').strip() or None,
            page=max(1, int(request.args.get('page', 1))),
            page_size=max(1, min(100, int(request.args.get('page_size', 20)))))
        with closing(get_db_connection()) as db, db.cursor() as cur:
            result = list_transactions(cur, shop_id, order_id or request.args.get('amazon_order_id', '').strip(), **options)
        return jsonify(status='success', data=result)
    except ValueError:
        return jsonify(status='error', message='请检查店铺、站点及分页参数'), 400
    except Exception:
        return jsonify(status='error', message='财务明细查询失败'), 500


@amazon_finances_bp.route('/amazon/orders/<order_id>/finances', methods=['GET'])
@login_required
@permission_required('amazon_finances:view')
def get_order_finances(order_id):
    return _read(order_id)


@amazon_finances_bp.route('/amazon/finances', methods=['GET'])
@login_required
@permission_required('amazon_finances:view')
def list_finances():
    return _read()


@amazon_finances_bp.route('/amazon/finances/sync', methods=['POST'])
@login_required
@permission_required('amazon_finances:sync')
@resource_guard('task_shop_finance')
def trigger_finances_sync():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify(status='error', message='请指定店铺和订单范围'), 400
    try:
        result = sync_orders(int(data.get('shop_id')), int(data.get('days_to', 3)),
                             int(data.get('days_from', 7)), data.get('order_ids'))
        if result['failed']:
            return jsonify(status='error', message='部分订单同步失败', data=result), 502
        return jsonify(status='success', message='同步完成', data=result)
    except FinanceBusy as exc:
        return jsonify(status='error', message=str(exc)), 409
    except (ValueError,TypeError):
        return jsonify(status='error', message='请检查当前店铺、订单编号和日期范围'), 400
    except Exception:
        return jsonify(status='error', message='财务同步未完成，请核查后重试'), 502


@amazon_finances_bp.route('/amazon/fba-storage-fees/sync', methods=['POST'])
@login_required
@permission_required('amazon_finances:sync')
@resource_guard('storage_fees')
def sync_fba_storage_fees():
    """
    触发 FBA 月度仓储费同步（同步等待报告生成，耗时约 1~3 分钟）

    请求体 (JSON):
        shop_id     (可选) 指定店铺ID，缺省同步所有启用店铺
        start_date  (可选) YYYY-MM-DD 数据起点，默认 120 天前
        end_date    (可选) YYYY-MM-DD 数据终点，默认今天
    """
    data = request.get_json() or {}
    shop_id = data.get('shop_id')
    start_date = data.get('start_date')
    end_date = data.get('end_date')

    try:
        if shop_id is not None and shop_id != '':
            shop_id = int(shop_id)
            result = sync_storage_fees(shop_id, start_date=start_date, end_date=end_date)
        else:
            result = sync_all_storage_fees(start_date=start_date, end_date=end_date)
        return jsonify({"status": "success", "message": "同步完成", "data": result})
    except ValueError as error:
        return jsonify({"status": "error", "message": f"店铺或日期参数无效：{error}"}), 400
    except Exception as e:
        print(f"[Finances] 仓储费同步异常: {e}")
        return jsonify({"status": "error", "message": str(e)}), 500
