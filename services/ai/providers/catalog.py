"""部署白名单。一个供应商可登记多个模型，每个模型单独绑定凭证槽和场景。"""
from types import MappingProxyType
from . import deepseek,openai,anthropic
from .credentials import credentials, value

# 只读配置与历史计费仅依赖各供应商公开的元数据，调用协议由 registry 绑定。
PROVIDERS=MappingProxyType({p.PROVIDER:p for p in (deepseek,openai,anthropic)})


def profiles(adapters):
    for name,adapter in adapters.items():
        default=adapter.request_spec()['model']
        for model in getattr(adapter,'MODELS',(default,)):
            yield name if model==default else name+'/'+model,adapter,model


def scene_defaults(adapters):
    """默认场景由适配器声明，重复声明在启动时暴露，禁止用遍历顺序选模型。"""
    result={}
    for key,adapter,model in profiles(adapters):
        for scene,bound in getattr(adapter,'DEFAULT_MODELS',{}).items():
            if bound!=model:continue
            if scene in result:raise ValueError('模型场景默认值重复')
            result[scene]=key
    return MappingProxyType(result)


def supports_scene(adapter,model,scene):
    only=getattr(adapter,'SCENE_ONLY',{}).get(model)
    return (not only or only==scene) and (scene in ('summary','declaration') or adapter.capabilities.tools)


def slots(provider):
    return ['default'] if getattr(PROVIDERS[provider],'CLIENT_CREDENTIALS',False) else list(credentials(provider))


def ready(provider,slot):
    """只公开可用性，预检和调用使用相同的服务端凭证。"""
    return provider in PROVIDERS and (slot=='default' or slot in slots(provider)) and bool(value(provider,slot))
