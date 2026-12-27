"""只允许部署时登记的模型。调用失败不跨供应商、不自动重发。"""
from types import MappingProxyType
from importlib import import_module
from . import policy, ledger
from .catalog import PROVIDERS, profiles, slots, ready, supports_scene, scene_defaults
from .contracts import Adapter, Failure

# 只从代码白名单加载协议。配置与请求参数均不能指定导入路径。
ADAPTERS: dict[str, Adapter] = MappingProxyType({
    name:import_module('.adapter',package.__name__) for name,package in PROVIDERS.items()
})
SCENES = scene_defaults(ADAPTERS)


def settings():
    revision, config=policy.current()
    base=policy.defaults(ADAPTERS,SCENES)
    return revision, policy.reconcile(config,base) if config else base


def readiness():
    """仅预检场景所需的本地配置，不验证外部网络或额度。"""
    revision,config=settings()
    result={}
    for scene in SCENES:
        try:
            _resolve(revision,config,scene)
            result[scene]='ready'
        except Failure as exc:
            result[scene]=str(exc)
    return result


def management():
    revision,config=settings()
    return {'revision':revision,'config':config,'unbound':[k for k,v in config['scenes'].items() if not v],'adapters':[
        {'id':key,'model':model,'provider':adapter.PROVIDER,'credentials':slots(adapter.PROVIDER),
         'scenes':[scene for scene in SCENES if supports_scene(adapter,model,scene)],
         'available':[s for s in slots(adapter.PROVIDER) if ready(adapter.PROVIDER,s)],'protocol':adapter.VERSION,
         'tools':adapter.capabilities.tools,'images':adapter.capabilities.images,'streaming':adapter.capabilities.streaming,
         'summary_limit':'max_tokens' in adapter.request_spec(summary=True),
         'peak_hint':getattr(PROVIDERS[adapter.PROVIDER],'PEAK_HINT',None),
         'max_output':adapter.request_spec().get('max_tokens',24000)}
        for key,adapter,model in profiles(ADAPTERS)]}


def choices(config=None):
    """只暴露个人助手可选的公开能力，托管和摘要使用独立场景策略。"""
    config=config or settings()[1]
    result = []
    for key,adapter,model in profiles(ADAPTERS):
        row=config['models'].get(key,{})
        if not supports_scene(adapter,model,'personal') or not row.get('enabled') or row.get('model')!=model:
            continue
        if not ready(adapter.PROVIDER,row['credential']):
            continue
        result.append({'id':adapter.PROVIDER+'/'+model,'model':model,'images':adapter.capabilities.images,
                       'streaming':row['stream'],'default':key==config['scenes']['personal'],
                       'proposal_default':key==config['scenes'].get('proposal')})
    return result


def resolve(scene, *, stream=False, images=False, title=False, selection=None):
    return _resolve(*settings(),scene,stream=stream,images=images,title=title,selection=selection)


def _resolve(revision,config,scene, *, stream=False, images=False, title=False, selection=None):
    key = config['scenes'].get(scene)
    if selection is not None:
        if scene not in ('personal','proposal') or not any(r['id']==selection for r in choices(config)):
            raise Failure('configuration', '所选模型未开放', {'billable':False})
        key=next(k for k,a,m in profiles(ADAPTERS) if a.PROVIDER+'/'+m==selection)
    row=config['models'].get(key)
    if not row:
        raise Failure('configuration','场景绑定的模型已下架，请重新选择并发布',{'billable':False})
    adapter = ADAPTERS.get(row['provider'])
    if not adapter or not row['enabled'] or (key,adapter,row['model']) not in profiles(ADAPTERS):
        raise Failure('configuration','模型版本已更改，请核对模型管理配置',{'billable':False})
    caps = adapter.capabilities
    if not ready(adapter.PROVIDER,row['credential']):
        raise Failure('configuration','场景绑定的模型凭证缺失',{'billable':False})
    if (images and not caps.images) or not supports_scene(adapter,row['model'],scene):
        raise Failure('configuration', '当前模型不支持所需能力', {'billable': False})
    spec=adapter.request_spec(scene=='summary')
    spec=dict(spec,model=row['model'],credential=row['credential'])
    if 'max_tokens' in spec:
        spec['max_tokens']=row['output_limit']
    return {**spec, 'scene':scene, 'policy_version':revision, 'timeout_seconds':row['timeout'],
            'stream':bool(stream and caps.streaming and row['stream']), 'title':bool(title and caps.title)}


def invoke(request, *, factory=None):
    spec = request['model_spec']
    adapter = ADAPTERS.get(spec['provider'])
    if not adapter or spec['model'] not in getattr(adapter,'MODELS',(adapter.request_spec()['model'],)) or adapter.VERSION != spec['protocol']:
        raise Failure('configuration', '任务绑定的模型版本不可用', {'billable': False})
    if not supports_scene(adapter,spec['model'],spec.get('scene')):
        raise Failure('configuration','任务绑定的模型不支持本场景',{'billable':False})
    if not factory and spec['provider'] in PROVIDERS and not ready(spec['provider'],spec.get('credential','default')):
        raise Failure('configuration','任务绑定的模型凭证不可用',{'billable':False})
    audit=request.get('_audit')
    if audit:
        return ledger.record(spec,audit,lambda: _invoke(adapter,request,factory))
    return _invoke(adapter,request,factory)


def _invoke(adapter,request,factory):
    spec=request['model_spec']
    try:
        client = (factory or adapter.create_client)()
    except Failure:
        raise
    except Exception:
        raise Failure('configuration','模型客户端初始化失败，未发送',{'billable':False}) from None
    try:
        try:
            reply,usage=adapter.generate(client, request)
        except Failure as exc:
            if exc.usage:
                exc.usage['policy_version']=spec.get('policy_version',0)
            raise
        return reply,{**usage,'policy_version':spec.get('policy_version',0)}
    finally:
        try:
            client.close()
        except Exception:
            pass


def analyze(_data, request):
    """只调用场景已冻结的适配器，业务流程不接触厂商客户端。"""
    return invoke(request)
