"""ERP AI 共享工具、提示词及商品授权目录。"""
from flask import Blueprint, request, Response
from services.ai.billing import reports
from blueprints.ai_http import protected
from services.ai import tools
from services.ai.actions import policy as actions
from services.ai.approvals import queries as approvals, service as reviews
from services.ai_chat import queue as personal_queue
from services.ai.plans import confirmations, executions as plan_executions
from services.ai.tasks import monitor
from services.ai.providers import policy, registry
from services.ai.tools import tool_activity
from services.ai.prompts import prompt_settings, management as prompt_management
from services.ai.workspace import access, products, catalog as workspace_catalog
from core.validation import DomainError

ai_platform_bp = Blueprint('ai_platform', __name__, url_prefix='/api/ai')
tool_admin = protected('ai_tools:manage')
prompt_admin = protected('ai_prompts:manage')
approval_access = protected('ai_approvals:view')


@ai_platform_bp.get('/approvals')
@approval_access
def approval_list():
    return approvals.listing(request.current_user['id'],request.args)


@ai_platform_bp.get('/approvals/count')
@approval_access
def approval_count():
    return approvals.listing(request.current_user['id'],{},badge=True)


@ai_platform_bp.get('/approvals/<int:pid>')
@approval_access
def approval_detail(pid):
    return reviews.detail(request.current_user['id'],pid,request.args.get('source'))


@ai_platform_bp.post('/approvals/<int:pid>/recheck')
@approval_access
def approval_recheck(pid):
    return reviews.recheck(request.current_user['id'],pid,request.get_json(silent=True),personal_queue.send),202


@ai_platform_bp.post('/approvals/preview')
@approval_access
def approval_preview():
    return reviews.batch(request.current_user['id'],request.get_json(silent=True),preview=True)


@ai_platform_bp.post('/approvals/batch')
@approval_access
def approval_batch():
    return reviews.batch(request.current_user['id'],request.get_json(silent=True))


@ai_platform_bp.get('/actions')
@protected('ai_actions:view')
def action_directory():
    codes=access.authorize(request.current_user['id'],'ai_actions:view')
    return actions.listing('ai_actions:edit' in codes)


@ai_platform_bp.put('/actions')
@protected('ai_actions:view')
def publish_action():
    actor=request.current_user['id']
    access.authorize(actor,'ai_actions:edit')
    return actions.publish(request.get_json(silent=True),actor)


@ai_platform_bp.get('/daily-plans/<plan_id>/confirmation')
@protected('ai_operations:manage')
def daily_confirmation(plan_id):
    return confirmations.view(plan_id,request.current_user['id'],daily=True)


@ai_platform_bp.post('/daily-plans/<plan_id>/confirmation')
@protected('ai_operations:manage')
def decide_daily(plan_id):
    return confirmations.decide(plan_id,request.get_json(silent=True),request.current_user['id'],daily=True),202


@ai_platform_bp.get('/daily-plans/<plan_id>/confirmation/executions')
@protected('ai_operations:manage')
def daily_records(plan_id):
    return plan_executions.records(plan_id,daily=True)


def platform_access(read, action=None):
    """入口和子页读取缺一不可，写入与批量导出还需独立授权。"""
    def check():
        codes = access.authorize(request.current_user['id'], 'ai_platform:view')
        for code in (read, action):
            if code and code not in codes:
                raise DomainError('缺少权限：' + code, 403)
        request.platform_codes = codes
    return protected(check)


model_reader = platform_access('ai_models:view')
usage_reader = platform_access('ai_usage:view')


def product_permission():
    permission='ai_tools:manage' if request.args.get('purpose')=='tools' else 'ai_chat:use'
    access.authorize(request.current_user['id'],permission)


@ai_platform_bp.get('/tools/statistics')
@tool_admin
def tool_usage_statistics():
    """只读已有工具频次/组合和模型用量，不自动付费分析或创建工具。"""
    return tool_activity.statistics(request.args)


@ai_platform_bp.get('/tools')
@tool_admin
def tool_directory():
    """只读代码注册的工具目录、参数及人工说明，打开不调用模型。"""
    return tools.listing()


@ai_platform_bp.get('/tools/<name>/sources')
@tool_admin
def tool_browser_sources(name):
    """只读列出所选托管ASIN的冻结资料与此工具真实调用记录。"""
    from services.ai.tools import browser
    target,_,_=browser.boundary(request.args.get('product_id',request.args.get('managed_id')),'product_id' in request.args)
    access.product(request.current_user['id'],target,'ai_tools:manage')
    return browser.sources(name,request.args)


@ai_platform_bp.post('/tools/<name>/preview')
@tool_admin
def tool_browser_preview(name):
    """只读浏览查询/测算返回，不创建AI任务、不允许提交方案或写Amazon。"""
    from services.ai.tools import browser
    body=configuration_body()
    if not isinstance(body,dict):raise DomainError('查询参数无效',422)
    target,_,_=browser.boundary(body.get('product_id',body.get('managed_id')),'product_id' in body)
    access.product(request.current_user['id'],target,'ai_tools:manage')
    result=browser.preview(name,body)
    if browser.contains_conversation(name,result.get('arguments')):
        access.authorize(request.current_user['id'],'ai_operations:manage')
    return result


def configuration_body():
    """单独限制配置大文本到128KB，不扩大每日执行等旧入口的8KB限制。"""
    if request.content_length is None or request.content_length>131072:raise DomainError('配置请求为空或超过128KB')
    return request.get_json(silent=True)


@ai_platform_bp.get('/prompts')
@prompt_admin
def prompt_configuration():
    """只读当前精简提示词、实际触发条件及默认值；不自动发布或调用AI。"""
    return prompt_management.listing()


@ai_platform_bp.put('/prompts')
@prompt_admin
def publish_prompt_configuration():
    """发布新的不可变提示词版本，不影响在途任务或覆盖旧草稿。"""
    prompt_settings.publish(configuration_body(),request.current_user['id'])
    return prompt_management.listing()


@ai_platform_bp.get('/prompts/versions')
@prompt_admin
def prompt_versions():
    """只读历史精简版本，回退也须用户另行确认发布。"""
    return prompt_settings.history()


@ai_platform_bp.post('/prompts/preview')
@prompt_admin
def preview_prompts():
    """用编辑文本及示例问答免费预览结构；无真实模型和平台调用。"""
    return prompt_management.preview(configuration_body())


@ai_platform_bp.put('/tools/<name>')
@tool_admin
def save_tool(name):
    """仅编辑白名单工具说明或启停，不能在页面编写SQL、URL或代码。"""
    return tools.update(name,configuration_body(),request.current_user['id'])


@ai_platform_bp.get('/products')
@protected(product_permission)
def workspace_products():
    return workspace_catalog.listing(request.args,request.current_user['id'],'ai_tools:manage' if request.args.get('purpose')=='tools' else 'ai_chat:use')


@ai_platform_bp.get('/products/resolve')
@protected('ai_chat:use')
def workspace_resolve():
    target=products.resolve(request.args.get('shop_id'),request.args.get('asin')) if request.args.get('asin') else products.resolve_sku(request.args.get('shop_id'),request.args.get('seller_sku'))
    access.product(request.current_user['id'],target)
    text=''
    if request.args.get('entry') in ('performance','storage'):
        text=prompt_settings.snapshot()['config']['prompts']['storage_question' if request.args.get('entry')=='storage' else 'performance_question']
        values={'asin':target['asin'],'sku':target['sku'],'report_date':str(request.args.get('report_date',''))[:10],'days':str(request.args.get('days',''))[:3], 'month':str(request.args.get('month',''))[:7]}
        for key,value in values.items():text=text.replace('{{ '+key+' }}',value)
    return {**products.public(target),'entry_question':text}


@ai_platform_bp.get('/models')
@model_reader
def model_settings():
    return {**registry.management(), 'editable': 'ai_models:edit' in request.platform_codes}


@ai_platform_bp.put('/models')
@platform_access('ai_models:view', 'ai_models:edit')
def publish_models():
    actor=request.current_user['id']
    policy.publish(request.get_json(silent=True),actor,registry.ADAPTERS,registry.SCENES)
    return {**registry.management(),'editable':True}


@ai_platform_bp.get('/usage')
@usage_reader
def model_usage():
    return monitor.usage(request.args.get('days','7'))


@ai_platform_bp.get('/usage/report')
@usage_reader
def billing_report():
    result=reports.report(request.args)
    return {**result, 'editable': 'ai_usage:edit' in request.platform_codes,
            'exportable': 'ai_usage:export' in request.platform_codes}


@ai_platform_bp.get('/usage/requests')
@usage_reader
def billing_requests():
    return reports.page(request.args)


@ai_platform_bp.post('/usage/estimates')
@platform_access('ai_usage:view', 'ai_usage:edit')
def billing_estimates():
    actor=request.current_user['id']
    return reports.supplemental(request.get_json(silent=True),actor)


@ai_platform_bp.get('/usage/export')
@platform_access('ai_usage:view', 'ai_usage:export')
def billing_export():
    from services.ai.billing.export import workbook
    return Response(workbook(request.args),
                    mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                    headers={'Content-Disposition':'attachment; filename=ai-usage.xlsx',
                             'Cache-Control':'no-store','X-Content-Type-Options':'nosniff'})


@ai_platform_bp.get('/tasks')
@platform_access('ai_tasks:view')
def task_monitor():
    return monitor.tasks(request.args.get('status',''),request.args.get('page',1,type=int))
