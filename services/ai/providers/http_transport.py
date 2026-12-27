"""外部模型共用单次传输。只使用已登记的服务端凭证，禁止重定向和自动重发。"""
import json
import time
import requests
from .contracts import Failure
from .credentials import value


def events(response, started, timeout):
    data = []
    for line in response.iter_lines(chunk_size=1024):
        if time.monotonic()-started > timeout:
            raise TimeoutError()
        if line.startswith(b'data:'):
            data.append(line[5:].strip())
        elif not line and data:
            yield json.loads(b'\n'.join(data))
            data = []


def run(client, request, url, headers, encode, decode):
    spec = request['model_spec']
    provider = spec['provider']
    key = value(provider,spec.get('credential','default'))
    if not key:
        raise Failure('configuration','模型凭证未配置',{'billable':False})
    update = request.get('progress') if spec['stream'] and not request.get('summary') else None
    try:
        payload = encode(request)
        payload['stream'] = bool(update)
    except (KeyError, TypeError, ValueError, AttributeError):
        raise Failure('configuration','模型消息转换失败，未发送',{'billable':False}) from None
    usage = dict(provider=provider,requested_model=spec['model'],billable=True)
    started = time.monotonic()
    try:
        timeout = spec['timeout_seconds']
        with client.post(url,headers=headers(key),json=payload,timeout=(10,timeout),
                         stream=bool(update),allow_redirects=False) as response:
            usage['http_status'] = response.status_code
            if response.status_code != 200:
                raise Failure('http_error','模型服务返回 HTTP '+str(response.status_code),usage)
            if update:
                update('',True)
            stream = events(response,started,timeout) if update else None
            content,calls,state = decode(stream if update else response.json(),update,usage)
            if update:
                update('' if calls else content,True)
            if len(content.encode()) <= 160000:
                usage['raw_output'] = content
            if (len(calls)>8 or (calls and request.get('summary')) or
                    (not request.get('summary') and 'raw_output' not in usage) or not (calls or content.strip())):
                raise Failure('invalid_output','模型返回内容不完整或超出范围',usage)
            wire = dict(role='assistant',content=content)
            if calls:
                if any(not isinstance(v,str) or not v or len(v.encode())>limit
                       for ident,name,args in calls for v,limit in ((ident,200),(name,150),(args,64000))):
                    raise ValueError()
                wire['tool_calls'] = [dict(id=i,type='function',function=dict(name=n,arguments=a)) for i,n,a in calls]
                if state:
                    wire['_provider_state'] = state
            return wire,usage
    except Failure:
        raise
    except (ValueError,TypeError,KeyError,IndexError,AttributeError):
        raise Failure('invalid_output','模型回包结构异常，未自动重发',usage) from None
    except Exception:
        raise Failure('unknown','模型请求未收到可靠回执，可能已计费，未自动重发',usage) from None
    finally:
        usage['elapsed_ms'] = round((time.monotonic()-started)*1000)


def counts(usage, inp, out, hit, write=0, parts=None):
    usage.update(cache_write_tokens=write,cache_writes=parts or {})
    if type(inp) is int and inp>=0:
        usage['prompt_tokens']=inp
        if type(hit) is int and type(write) is int and write>=0 and 0<=hit<=inp-write:
            usage.update(prompt_cache_hit_tokens=hit,prompt_cache_miss_tokens=inp-hit-write)
    if type(out) is int and out>=0:
        usage['completion_tokens']=out
        if 'prompt_tokens' in usage:
            usage['total_tokens']=inp+out


create_client = requests.Session
