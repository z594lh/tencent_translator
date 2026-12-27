"""OpenAI Responses 无状态工具协议。加密推理项仅随本次调用链回传。"""
from ..contracts import Capabilities, Failure
from ..http_transport import run, counts, create_client
from . import PROVIDER, WRITE_KEYS

VERSION='responses-v1'
MODELS=('gpt-4.1','gpt-4.1-mini','gpt-5-mini')
capabilities=Capabilities(True,True,True)


def request_spec(summary=False):
    spec=dict(provider=PROVIDER,protocol=VERSION,model=MODELS[0],timeout_seconds=120)
    if not summary:
        spec['max_tokens']=24000
    return spec


def encode(request):
    spec=request['model_spec']
    items=[]
    for msg in request['messages']:
        role,value=msg['role'],msg['content']
        if role=='tool':
            items.append(dict(type='function_call_output',call_id=msg['tool_call_id'],output=value))
            continue
        if msg.get('_provider_state'):
            items.extend(msg['_provider_state'])
            continue
        if isinstance(value,list):
            value=[dict(type='input_image',image_url=p['image_url']['url']) if p['type']=='image_url'
                   else dict(type='input_text',text=p['text']) for p in value]
        if value:
            items.append(dict(role=role,content=value))
        for call in msg.get('tool_calls',[]):
            items.append(dict(type='function_call',call_id=call['id'],**call['function']))
    body=dict(model=spec['model'],input=items,store=False,include=['reasoning.encrypted_content'])
    if 'max_tokens' in spec:
        body['max_output_tokens']=spec['max_tokens']
    if request.get('tools'):
        body['tools']=[{**t['function'],'strict':False,'type':'function'} for t in request['tools']]
    return body


def decode(source,update,usage):
    result=source
    if update:
        partial=''
        result={}
        for event in source:
            if event['type']=='response.output_text.delta':
                partial+=event['delta']
                update(partial)
            elif event['type'] in ('response.completed','response.incomplete','response.failed'):
                result=event['response']
                break
    token=result.get('usage') or {}
    details=token.get('input_tokens_details') or {}
    timed=details.get('cache_write_tokens_details') or {}
    parts={k:timed['ttl_'+k[6:]+'_tokens'] for k in WRITE_KEYS if 'ttl_'+k[6:]+'_tokens' in timed}
    counts(usage,token.get('input_tokens'),token.get('output_tokens'),details.get('cached_tokens'),
           details.get('cache_write_tokens',sum(parts.values())),parts)
    usage.update(request_id=result.get('id'),returned_model=result.get('model'),finish_reason=result.get('status'))
    if result.get('status')!='completed':
        reason=(result.get('incomplete_details') or {}).get('reason')
        usage['stop_kind']=({'max_output_tokens':'output_limit','content_filter':'refused'}.get(reason,'unknown')
                            if result.get('status')=='incomplete' else 'unknown')
        raise Failure('incomplete_output','模型回复未完整结束',usage)
    output=result['output']
    if any(part.get('type')=='refusal' for item in output if item['type']=='message' for part in item['content']):
        usage['stop_kind']='refused'
        raise Failure('incomplete_output','模型拒绝了本次请求',usage)
    text=''.join(part['text'] for item in output if item['type']=='message'
                 for part in item['content'] if part['type']=='output_text')
    calls=[(item['call_id'],item['name'],item['arguments']) for item in output if item['type']=='function_call']
    usage['stop_kind']='tool_calls' if calls else 'completed'
    return text,calls,output


def generate(client,prepared):
    return run(client,prepared,'https://api.openai.com/v1/responses',
               lambda key:{'Authorization':'Bearer '+key},encode,decode)
