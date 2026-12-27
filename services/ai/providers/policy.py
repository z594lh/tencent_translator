"""不可变策略版本。只保存已注册模型、调用参数与费率，不接受 URL 或密钥。"""
import json
import re
from services.ai.billing.pricing import BASE, quote, split, tariff
import pymysql
from .catalog import PROVIDERS, profiles, slots, ready, supports_scene
from services.ai import database
from services.ai.core.codec import dumps
from services.listing_performance.common import DomainError

PRICE_KEYS = BASE


def current():
    with database.transaction() as cur:
        cur.execute('SELECT id,config_json FROM ai_model_policies ORDER BY id DESC LIMIT 1')
        row = cur.fetchone()
    return (row['id'], json.loads(row['config_json'])) if row else (0, None)


def defaults(adapters, scenes):
    options = {}
    for name, adapter, model in profiles(adapters):
        spec = adapter.request_spec()
        provider=PROVIDERS[adapter.PROVIDER]
        options[name] = dict(provider=adapter.PROVIDER, credential="default", enabled=name in scenes.values(), stream=adapter.capabilities.streaming,
                             timeout=int(spec.get('timeout_seconds', 120)), output_limit=spec.get('max_tokens', 24000),
                             model=model, currency=provider.CURRENCY,
                             rates=dict.fromkeys(PRICE_KEYS+provider.WRITE_KEYS, ''))
        if hasattr(provider,'band'):
            options[name]['peak_rates']=None
    return {'scenes':dict(scenes), 'models':options}


def reconcile(saved,base):
    """只生成当前可编辑视图。型号改名或下架不能把旧授权、价格转给新型号。"""
    by_id={(r['provider'],r['model']):key for key,r in base['models'].items()}
    aliases={}
    for row in base['models'].values():
        row['enabled']=False
    for old,values in saved['models'].items():
        key=by_id.get((values.get('provider',old.split('/')[0]),values['model']))
        if not key:
            continue
        aliases[old]=key
        row=base['models'][key]
        row['currency']=saved.get('currency',row['currency'])
        for field in ('enabled','stream','timeout','output_limit','credential','currency'):
            if field in values:
                row[field]=values[field]
        if not row['enabled'] and row['credential'] not in slots(row['provider']):
            row['credential']='default'
        for field in ('rates','peak_rates'):
            if field in row and values.get(field) is not None:
                row[field]={k:values[field].get(k,'') for k in row['rates']}
    for scene in base['scenes']:
        # 旧版本的商品申报由独立脚本固定调用，升级沿用原场景专用型号。
        if scene=='declaration' and scene not in saved['scenes']:
            key=base['scenes'][scene]
            if key in base['models'] and key not in aliases.values():
                base['models'][key]['enabled']=True
                continue
        base['scenes'][scene]=aliases.get(saved['scenes'].get(scene),'')
    return base


def validate(config, adapters, scenes):
    def require(condition):
        if not condition:
            raise DomainError('模型、场景、超时、输出上限或费率配置不合法',422)
    base = defaults(adapters, scenes)
    require(isinstance(config,dict) and config.keys()==base.keys())
    require(isinstance(config['models'],dict) and config['models'].keys()==base['models'].keys())
    require(isinstance(config['scenes'],dict) and config['scenes'].keys()==scenes.keys())
    for name, model in config['models'].items():
        template = base['models'][name]
        require(isinstance(model,dict) and model.keys()==template.keys() and model['model']==template['model'])
        require(model['provider']==template['provider'] and isinstance(model['credential'],str))
        require(type(model['enabled']) is bool and type(model['stream']) is bool)
        if not model['enabled'] and model['credential'] not in slots(template['provider']):
            model['credential']='default'
        if model['enabled'] and not ready(model['provider'],model['credential']):
            raise DomainError('请先在服务器配置所选模型的凭证',422)
        require(not model['stream'] or adapters[model['provider']].capabilities.streaming)
        require(type(model['timeout']) is int and 30<=model['timeout']<=180)
        require(type(model['output_limit']) is int and 1024<=model['output_limit']<=template['output_limit'])
        require(model['currency'] in ('CNY','USD'))
        tiers=[model['rates']]
        if model.get('peak_rates') is not None:
            tiers.append(model['peak_rates'])
        for rates in tiers:
            require(isinstance(rates,dict) and rates.keys()==template['rates'].keys())
            require(all(isinstance(x,str) and (x=='' or re.fullmatch(r'[0-9]{1,6}(?:\.[0-9]{1,6})?',x)) for x in rates.values()))
    for scene, name in config['scenes'].items():
        require(isinstance(name,str) and name in config['models'] and config['models'][name]['enabled'])
        bound=config['models'][name]
        require(supports_scene(adapters[bound['provider']],bound['model'],scene))
    return config


def publish(body, actor, adapters, scenes):
    if not isinstance(body,dict) or set(body)!= {'revision','config'} or type(body['revision']) is not int:
        raise DomainError('参数错误',422)
    config=validate(body['config'],adapters,scenes)
    if current()[0]!=body['revision']:
        raise DomainError('配置已更新，请刷新后重试',409)
    try:
        with database.transaction(True) as cur:
            cur.execute('INSERT INTO ai_model_policies(id,config_json,actor_id,created_at) VALUES(%s,%s,%s,UTC_TIMESTAMP(3))',
                        (body['revision']+1,dumps(config),actor))
    except pymysql.IntegrityError:
        raise DomainError('配置已更新，请刷新后重试',409) from None


def estimate(usage, config, at=None):
    """按调用冻结的版本计价。缓存拆分未知时不假设命中率。"""
    price=tariff(config,usage.get('provider'),usage.get('requested_model'),at)
    return quote(split(usage),price).get('amount')
