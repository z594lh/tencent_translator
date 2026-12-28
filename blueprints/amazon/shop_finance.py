"""店铺财务只读查询。同步只由独立任务执行。"""
import json
from functools import wraps

from flask import Blueprint, Response, jsonify, request, send_file, current_app

from blueprints.user_auth import login_required, permission_required
from services.amazon_finance import queries
from services.business_reports import reconciliation
from services.amazon_finance.export import workbook
from services.mysql_service import get_db_connection

shop_finance_bp = Blueprint('shop_finance',__name__,url_prefix='/api/shop-finance')


@shop_finance_bp.after_request
def no_cache(response):
    response.headers['Cache-Control'] = 'private, no-store'
    return response


def read(fn=None, *, exporting=False, business=False):
    """先验证访问权限，再打开只读事务。"""
    if fn is None:
        return lambda endpoint: read(endpoint, exporting=exporting, business=business)

    @wraps(fn)
    def handler():
        db = get_db_connection()
        try:
            with db.cursor() as cur:
                cur.execute('START TRANSACTION READ ONLY')
                data = fn(cur,request.args)
                if isinstance(data,Response):
                    return data
                return Response(json.dumps(dict(status='success',data=data),default=queries.scalar,ensure_ascii=False),
                                mimetype='application/json')
        except queries.Invalid as exc:
            return jsonify(status='error',message=str(exc)),400
        except Exception as exc:
            current_app.logger.error('店铺财务查询异常 %s %s',fn.__name__,type(exc).__name__)
            return jsonify(status='error',message='财务数据读取失败，请检查同步记录及迁移状态'),500
        finally:
            db.close()
    if business:
        handler = permission_required('reports:page')(handler)
    if exporting:
        handler = permission_required('shop_finance:export')(handler)
    return login_required(permission_required('shop_finance:view')(handler))


@shop_finance_bp.get('/options')
@read
def options(cur,args):
    return queries.options(cur)


@shop_finance_bp.get('/summary')
@read
def summary(cur,args):
    return queries.summary(cur,queries.period(cur,args),args.get('view','full'))


@shop_finance_bp.get('/business')
@read(business=True)
def compare_business(cur,args):
    return reconciliation.compare(cur,args,trace=args.get('trace')=='1')


@shop_finance_bp.get('/lines')
@read
def lines(cur,args):
    return queries.lines(cur,queries.period(cur,args),args)


@shop_finance_bp.get('/detail')
@read
def detail(cur,args):
    return queries.detail(cur,queries.period(cur,args),args.get('transaction_id'))


@shop_finance_bp.get('/settlement')
@read
def settlement(cur,args):
    return queries.settlement(cur,queries.period(cur,args),args)


@shop_finance_bp.get('/export')
@read(exporting=True)
def export(cur,args):
    return send_file(workbook(cur,queries.period(cur,args),args),download_name='shop-finance.xlsx',
        as_attachment=True,mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
