"""登录后检查显式店铺参数。跨店查询、资源编号及异步执行仍须在各自业务边界校验。"""
from flask import g, request
from core.database import transaction
from core.validation import DomainError
from services.permissions.shop_scope import resolve, require_file


def _shops(value):
    if isinstance(value, dict):
        for key, item in value.items():
            if key in ('shop_id','shop_ids','shopId'):
                for sid in (item if isinstance(item,list) else [item]):
                    if sid not in (None,'','all'):
                        yield from str(sid).split(',')
            elif isinstance(item,(list,dict)):
                yield from _shops(item)
    elif isinstance(value, list):
        for item in value:
            yield from _shops(item)


def authorize(user):
    if getattr(getattr(g,'shop_scope',None),'actor',None) == user['id']:
        return
    if request.endpoint in ('fba_tools.split_pdf_route','fba_tools.edit_pdf'):
        # 本地 PDF 处理只涉及上传内容，沿用工具权限。
        return
    with transaction() as cur:
        scope = resolve(cur,user['id'])
    g.shop_scope = scope
    if scope.admin:
        return
    sources = [request.view_args,request.args.to_dict(flat=False),request.form.to_dict(flat=False)]
    if request.is_json:
        sources.append(request.get_json(silent=True))
    for source in sources:
        for sid in _shops(source):
            scope.require(sid)
    module = request.blueprint
    action = request.endpoint.split('.')[-1]
    if module in ('fba_tools','amazon_invoice_export') and 'task_id' in request.view_args:
        with transaction() as cur:
            require_file(cur,module,request.view_args['task_id'],scope)
    if module=='cron' or (module=='shops' and action in
            ('list_applications','save_application','create_shop','set_default_shop')):
        raise DomainError('全局配置或跨店任务仅限管理员',403)
    if (module,action) in {('advertising_manage','trigger_entity_sync_all'),
                           ('advertising','trigger_sync_all'),('reports','trigger_yesterday_reports')}:
        raise DomainError('请按店铺单独同步',403)
    if module in ('reports','amazon_finances','advertising') and request.method not in ('GET','HEAD'):
        data = request.get_json(silent=True) if request.is_json else request.form
        if module == 'reports' and action in ('import_ad_spend','import_refund_records') and isinstance(data,dict):
            if isinstance(data.get('records'),list) and all(isinstance(r,dict) and scope.allows(r.get('shop_id')) for r in data['records']):
                return
        if not isinstance(data,dict) or not scope.allows(data.get('shop_id')):
            raise DomainError('请指定一个有权限的店铺',403)
