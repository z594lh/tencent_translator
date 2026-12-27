"""DeepSeek原生工具/自然文本传输；思考字段仅在本任务内回传，不持久化或展示。"""
from types import SimpleNamespace as Record
import time
from openai import APIStatusError
from .client import get_deepseek_client
from . import PROVIDER
from ..contracts import Failure, Capabilities

MODEL = 'deepseek-flash'
DECLARATION_MODEL='deepseek-v4-flash'
MODELS=(MODEL,DECLARATION_MODEL)
SCENE_ONLY={DECLARATION_MODEL:'declaration'}
DEFAULT_MODELS={**dict.fromkeys(('personal','proposal','guidance','daily','summary'),MODEL),
                'declaration':DECLARATION_MODEL}
MAX_OUTPUT_TOKENS = 24000
capabilities = Capabilities(tools=True, images=True, streaming=True, title=True)

VERSION='deepseek-native-tools-v1'
TIMEOUT=120.0


def request_spec(summary=False):
    """描述真实参数；不再启用整段JSON回答或自定义final_plan协议。"""
    spec = {'provider':PROVIDER,'model':MODEL,'timeout_seconds':TIMEOUT,'max_retries':0,
            'thinking':{'type':'disabled' if summary else 'enabled'},
            'stream':False,'response_format':'text','protocol':VERSION}
    if not summary:
        spec['max_tokens'] = MAX_OUTPUT_TOKENS
    return spec


def create_client():
    """复用现有凭据，关闭SDK自动重试，防止未知回执重复收费。"""
    try:return get_deepseek_client().with_options(timeout=TIMEOUT,max_retries=0)
    except Exception:raise Failure('configuration','DeepSeek配置不可用，尚未调用模型',{'billable':False}) from None


def assemble(stream,update):
    text=reasoning=title=''
    calls={}
    finish=usage=None
    model=rid=''
    try:
        update('',True)
        for part in stream:
            rid=part.id or rid
            model=part.model or model
            usage=getattr(part,'usage',None) or usage
            if not part.choices:continue
            choice=part.choices[0]
            finish=choice.finish_reason or finish
            delta=choice.delta
            if not delta:continue
            title+=getattr(delta,'title',None) or ''
            reasoning+=getattr(delta,'reasoning_content',None) or ''
            text+=delta.content or ''
            if len(text)>160000:raise ValueError('stream length')
            for fragment in delta.tool_calls or []:
                if type(fragment.index) is not int or not 0<=fragment.index<8:raise ValueError('tool index')
                call=calls.setdefault(fragment.index,Record(id='',function=Record(name='',arguments='')))
                call.id+=fragment.id or ''
                if fragment.function:
                    call.function.name+=fragment.function.name or ''
                    call.function.arguments+=fragment.function.arguments or ''
                    if len(call.function.arguments)>64000:raise ValueError('tool length')
            update(text)
        update('' if calls else text,True)
    finally:
        stream.close()
    message=Record(content=text,reasoning_content=reasoning,title=title,tool_calls=[calls[i] for i in sorted(calls)])
    return Record(id=rid,model=model,usage=usage,choices=[Record(message=message,finish_reason=finish)])


def generate(client,prepared):
    """一次原生调用；当前任务可带工具，摘要调用只有自然问答，不记录隐式思维链。"""
    summary=bool(prepared.get('summary'));usage={'provider':PROVIDER,'billable':True,'requested_model':prepared['model_spec']['model']}
    started=time.monotonic()
    try:
        spec = prepared['model_spec']
        if spec['timeout_seconds']!=TIMEOUT:
            client=client.with_options(timeout=spec['timeout_seconds'])
        params={'model':spec['model'],'messages':prepared['messages'],'stream':False,
                'extra_body':{'thinking':spec['thinking']}}
        if 'max_tokens' in spec:
            params['max_tokens'] = spec['max_tokens']
        if prepared.get('tools'):params.update(tools=prepared['tools'],tool_choice='auto')
        if spec['model']==DECLARATION_MODEL:
            # 保留原申报调用的温度和模型默认思考设置。
            params.pop('extra_body')
            params['temperature']=0.3
        elif not summary:params['extra_body']['reasoning_effort']='high'
        if spec['stream'] and prepared.get('progress') and not summary:
            params.update(stream=True,stream_options={'include_usage':True})
            if prepared.get('title'):params['extra_body']['title']={'enabled':True}
            reply=assemble(client.chat.completions.create(**params),prepared['progress'])
        else:
            reply=client.chat.completions.create(**params)
        usage.update(request_id=str(getattr(reply,'id','') or '')[:200],returned_model=str(getattr(reply,'model','') or '')[:100],elapsed_ms=round((time.monotonic()-started)*1000))
        counts=getattr(reply,'usage',None)
        for key in ('prompt_tokens','completion_tokens','total_tokens','prompt_cache_hit_tokens','prompt_cache_miss_tokens'):
            value=getattr(counts,key,None)
            if type(value) is int and value>=0:usage[key]=value
        choice=reply.choices[0];message=choice.message;content=message.content;calls=getattr(message,'tool_calls',None) or []
        usage['finish_reason']=choice.finish_reason
        usage['stop_kind']={'stop':'completed','tool_calls':'tool_calls','length':'output_limit',
                            'content_filter':'refused'}.get(choice.finish_reason,'unknown')
        if prepared.get('title') and isinstance(getattr(message,'title',None),str):
            usage['title']=message.title.strip()[:120]
        if isinstance(content,str) and len(content.encode('utf8'))<=160000:usage['raw_output']=content
        if choice.finish_reason not in ('stop','tool_calls') or len(calls)>8 or (content is not None and (not isinstance(content,str) or (not summary and len(content.encode('utf8'))>160000))):
            raise Failure('incomplete_output','模型输出被截断、超限或未正常结束；保留原回执，不自动重发',usage)
        wire={'role':'assistant','content':content or ''}
        if calls:
            wire['tool_calls']=[{'id':r.id,'type':'function','function':{'name':r.function.name,'arguments':r.function.arguments}} for r in calls]
            for row in wire['tool_calls']:
                if not isinstance(row['id'],str) or not 1<=len(row['id'])<=200 or not isinstance(row['function']['name'],str) or not isinstance(row['function']['arguments'],str) or len(row['function']['arguments'].encode('utf8'))>64000:raise Failure('invalid_output','模型工具调用结构无效，未执行工具',usage)
        elif not wire['content'].strip():raise Failure('invalid_output','模型没有返回自然回答或工具调用；未自动重发',usage)
        reasoning=getattr(message,'reasoning_content',None)
        if not summary and isinstance(reasoning,str):wire['reasoning_content']=reasoning
        return wire,usage
    except Failure:raise
    except APIStatusError as error:
        usage.update(http_status=error.status_code,elapsed_ms=round((time.monotonic()-started)*1000))
        raise Failure('http_error','DeepSeek返回HTTP '+str(error.status_code)+'；请核对服务或额度，不自动重发',usage) from None
    except (ValueError,TypeError,AttributeError,IndexError,RecursionError):raise Failure('invalid_output','DeepSeek回包结构异常，原回执已保留，不自动重发',usage) from None
    except Exception:raise Failure('unknown','模型请求未收到可靠回执，可能已计费；仅核对原记录，不自动重发',usage) from None
