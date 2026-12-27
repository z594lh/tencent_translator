"""Anthropic Messages 协议，工具回执与同一轮的用户提醒合并发送。"""
from ..contracts import Capabilities, Failure, json_object
from ..http_transport import run, counts, create_client
from . import PROVIDER, WRITE_KEYS
from services.ai.core.codec import dumps

VERSION='messages-2023-06-01'
MODELS=('claude-sonnet-4-6','claude-haiku-4-5')
capabilities=Capabilities(True,True,True)


def request_spec(summary=False):
    # Messages 协议必须明确输出上限，摘要也使用管理员配置。
    return dict(provider=PROVIDER,protocol=VERSION,model=MODELS[0],timeout_seconds=120,max_tokens=24000)


def image(part):
    prefix,data=part['image_url']['url'].split(',',1)
    if prefix not in ('data:image/jpeg;base64','data:image/png;base64','data:image/webp;base64','data:image/gif;base64'):
        raise ValueError()
    return dict(type='image',source=dict(type='base64',media_type=prefix[5:-7],data=data))


def encode(request):
    spec=request['model_spec']
    rows=[]
    body=dict(model=spec['model'],max_tokens=spec['max_tokens'],messages=rows)
    for msg in request['messages']:
        role,value=msg['role'],msg['content']
        if role=='system':
            body['system']=value
            continue
        if role=='tool':
            role='user'
            blocks=[dict(type='tool_result',tool_use_id=msg['tool_call_id'],content=value)]
        else:
            if isinstance(value,list):
                blocks=[image(p) if p['type']=='image_url' else p for p in value]
            else:
                blocks=[dict(type='text',text=value)] if value else []
            for call in msg.get('tool_calls',[]):
                blocks.append(dict(type='tool_use',id=call['id'],name=call['function']['name'],
                                   input=json_object(call['function']['arguments'])))
        if rows and rows[-1]['role']==role:
            rows[-1]['content'].extend(blocks)
        else:
            rows.append(dict(role=role,content=blocks))
    if request.get('tools'):
        body['tools']=[dict(name=t['name'],description=t.get('description',''),input_schema=t['parameters'])
                       for t in (row['function'] for row in request['tools'])]
    return body


def assemble(events,update):
    result={}
    partial=''
    for event in events:
        kind=event['type']
        if kind=='message_start':
            result=event['message']
        elif kind=='content_block_start':
            result['content'].append(event['content_block'])
        elif kind=='content_block_delta':
            block=result['content'][event['index']]
            delta=event['delta']
            if delta['type']=='text_delta':
                block['text']+=delta['text']
                partial+=delta['text']
                update(partial)
            elif delta['type']=='input_json_delta':
                block['args']=block.get('args','')+delta['partial_json']
        elif kind=='message_delta':
            result.update(event['delta'])
            result['usage'].update(event['usage'])
        elif kind=='message_stop':
            return result
    return {**result,'stop_reason':None}


def decode(source,update,usage):
    result=assemble(source,update) if update else source
    token=result.get('usage') or {}
    hit=token.get('cache_read_input_tokens')
    timed=token.get('cache_creation') or {}
    parts={k:timed['ephemeral_'+k[6:]+'_input_tokens'] for k in WRITE_KEYS if 'ephemeral_'+k[6:]+'_input_tokens' in timed}
    write=token.get('cache_creation_input_tokens',sum(parts.values()))
    inp=token.get('input_tokens')
    total=inp+hit+write if type(inp) is int and type(hit) is int and type(write) is int else None
    counts(usage,total,token.get('output_tokens'),hit,write,parts)
    usage.update(request_id=result.get('id'),returned_model=result.get('model'),finish_reason=result.get('stop_reason'))
    usage['stop_kind']={'end_turn':'completed','tool_use':'tool_calls','max_tokens':'output_limit',
                        'model_context_window_exceeded':'context_limit','refusal':'refused'}.get(result.get('stop_reason'),'unknown')
    if result.get('stop_reason') not in ('end_turn','tool_use'):
        raise Failure('incomplete_output','模型回复未完整结束',usage)
    blocks=result['content']
    text=''.join(b['text'] for b in blocks if b['type']=='text')
    calls=[(b['id'],b['name'],b.get('args') or dumps(b['input'])) for b in blocks if b['type']=='tool_use']
    if bool(calls)!=(result['stop_reason']=='tool_use'):
        raise ValueError()
    return text,calls,None


def generate(client,prepared):
    return run(client,prepared,'https://api.anthropic.com/v1/messages',
               lambda key:{'x-api-key':key,'anthropic-version':'2023-06-01'},encode,decode)
