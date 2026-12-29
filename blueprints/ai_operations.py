"""每日托管、托管指导和运行记录。"""
from flask import Blueprint, request
from blueprints.ai_http import protected
from core.validation import DomainError, positive_id
from services.ai.commerce import repository
from services.ai_operations import managed_store, managed_queries, daily_runner, execution_recovery, optimization_history, daily_queue
from services.ai.workspace import access


ai_operations_bp = Blueprint('ai_operations', __name__, url_prefix='/api/ai-operations')


def authorize():
    access.authorize(request.current_user['id'],'ai_operations:manage')


endpoint = protected(authorize)


@ai_operations_bp.get('/options')
@endpoint
def options():
    """只读返回支持店铺与本店可托管商品选项。"""
    shop = positive_id(request.args['shop_id'], 'shop_id') if request.args.get('shop_id') else None
    return repository.options(shop)


def request_body():
    """限制托管配置/运行请求体大小，不接受浏览器提交的模型资料。"""
    if request.content_length is None or request.content_length > 8192:
        raise DomainError('托管操作请求为空或超过8KB')
    return request.get_json(silent=True)


@ai_operations_bp.get('/managed')
@endpoint
def managed_list():
    """分页返回托管列表与当前保留的会话运行摘要。"""
    return managed_queries.listing(request.args)


@ai_operations_bp.post('/managed')
@endpoint
def add_managed():
    """通过AI托管权限保存配置及AI负责交接，不要求普通人工分配权限。"""
    authorize_assignment()
    return managed_store.add(request_body(),request.current_user['id'])


@ai_operations_bp.patch('/managed/<managed_id>')
@endpoint
def change_managed(managed_id):
    """显式暂停或恢复托管，不立即修改商品或广告。"""
    body=request_body()
    if isinstance(body,dict) and body.get('enabled') is True:authorize_assignment()
    return managed_store.set_enabled(managed_id,body,request.current_user['id'])


def authorize_assignment():
    """AI负责交接属于专用托管权限，普通人工负责人分配保持原有权限。"""
    authorize()


@ai_operations_bp.route('/managed/<managed_id>/operator-chat',methods=['GET','POST'])
@endpoint
def operator_conversation(managed_id):
    """沿用托管管理权限，不接受个人会话编号和客户端指定的执行人。"""
    from services.ai_operations import operator_chat
    if request.method=='GET':return operator_chat.history(managed_id,request.args)
    if not request.content_length or request.content_length>65536:
        raise DomainError('指导消息为空或超出长度限制',413)
    return operator_chat.send(managed_id,request.current_user['id'],request.get_json(silent=True)),202


@ai_operations_bp.get('/managed/<managed_id>/runs')
@endpoint
def managed_history(managed_id):
    """只读分页查询指定托管ASIN的每日会话历史。"""
    return optimization_history.listing(managed_id,request.args)


@ai_operations_bp.get('/history/<source>/<record_id>')
@endpoint
def unified_history_detail(source,record_id):
    """每日与人工共用详情入口；旧记录返回明确占位，不恢复旧方案。"""
    return optimization_history.detail(source,record_id)


@ai_operations_bp.post('/managed/<managed_id>/run')
@endpoint
def run_managed(managed_id):
    """显式登记当天统一队列，拒绝浏览器自定义日期和方案，不在HTTP等待模型。"""
    if request_body()!={}:raise DomainError('立即运行不接受任意日期或自定义方案参数')
    return daily_queue.enqueue(managed_id,request.current_user['id']),202


@ai_operations_bp.get('/runs/<run_id>')
@endpoint
def managed_run_detail(run_id):
    """只读返回优化详情弹框所需的保存会话与执行资料。"""
    return optimization_history.detail('daily',run_id)


@ai_operations_bp.post('/runs/<run_id>/retry-ads')
@endpoint
def retry_unsent_ads(run_id):
    """明确确认后，仅补原方案确定未发送的广告；不重新调用AI或重放Listing。"""
    return execution_recovery.retry_ads(run_id, request_body(), request.current_user['id'], authorize)
