"""统一拆分模型回执。币种与价格以调用时或补算选定的策略版本为准。"""
from decimal import Decimal
from ..providers.catalog import PROVIDERS

BASE=('input','cached','output')
MILLION=Decimal(1000000)


def tariff(config,provider,model,at=None):
    for key,row in (config or {}).get('models',{}).items():
        if row.get('provider',key)==provider and row['model']==model:
            band='全天'
            if row.get('peak_rates'):
                resolve_band=getattr(PROVIDERS.get(provider),'band',None)
                if not resolve_band:
                    return {'reason':'该供应商的分时计费规则不可用'}
                band=resolve_band(at)
                if not band:
                    return {'reason':'缺少计费时间或对应年度的节假日日历'}
            rates=row['peak_rates'] if band=='高峰' else row['rates']
            return dict(currency=row.get('currency',config.get('currency','CNY')),rates=rates,band=band)


def valid(n):
    return type(n) is int and n>=0


def split(usage):
    inp,out,hit,miss=(usage.get(k) for k in ('prompt_tokens','completion_tokens','prompt_cache_hit_tokens','prompt_cache_miss_tokens'))
    parts=usage.get('cache_writes') or {}
    write=usage.get('cache_write_tokens',0)
    if hit is None and valid(inp) and valid(miss):
        hit=inp-miss
    known=(valid(inp) and valid(hit) and valid(write) and hit+write<=inp
           and (miss is None or valid(miss) and hit+write+miss==inp))
    return dict(input=inp if valid(inp) else None,output=out if valid(out) else None,
                cached=hit if known else None,ordinary=inp-hit-write if known else None,
                write=write if valid(write) else None,parts=parts)


def quote(tokens,price):
    """仅计算可以核对的项目。未报告命中时，不臆测命中率。"""
    inp,out,hit,ordinary,write=(tokens[k] for k in ('input','output','cached','ordinary','write'))
    if inp is None or out is None:
        return {'reason':'用量回执不完整'}
    if hit is None:
        return {'reason':'缓存拆分缺失或不一致'}
    if not price:
        return {'reason':'没有匹配的费率版本'}
    if 'reason' in price:
        return price
    rates=price['rates']
    parts=tokens['parts']
    if (not isinstance(parts,dict) or not all(k.startswith('write_') and valid(v) for k,v in parts.items())
            or sum(parts.values())!=write):
        return {'reason':'缺少缓存写入时长明细'}
    units={'input':ordinary,'cached':hit,'output':out,**parts}
    if any(n and not rates.get(k) for k,n in units.items()):
        return {'reason':'费率未填完整'}
    charges={k:Decimal(rates[k])*n/MILLION if n else Decimal(0) for k,n in units.items()}
    amount=sum(charges.values())
    saving=None
    if rates.get('input'):
        saving=Decimal(rates['input'])*inp/MILLION-(amount-charges['output'])
    return dict(amount=amount,saving=saving,charges=charges,currency=price['currency'],rates=rates,band=price.get('band','全天'))
