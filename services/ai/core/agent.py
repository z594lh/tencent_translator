"""共享工具循环。调用、业务工具、审计与可编辑文字由场景入口注入。"""
import time
from copy import deepcopy
from dataclasses import dataclass
from typing import Callable
from services.listing_performance.common import DomainError
from .codec import dumps,digest
from ..providers import contracts as plan_provider
from . import budget as task_budget
from .working import compact
from .prefix import initial

@dataclass(frozen=True)
class Ports:
    append: Callable
    text: Callable
    render: Callable
    repair: Callable
    activity: Callable


VERSION='native-tools-v1'
MAX_CALLS=64
MAX_TOOL_CALLS=256
MAX_ELAPSED_SECONDS=540


def audit_messages(messages):
    """审计只保存自然内容和工具协议；思考字段只留hash，不保存隐式思维链原文。"""
    result=[]
    for message in messages:
        row={k:v for k,v in message.items() if k not in ('reasoning_content','_provider_state')}
        if message.get('reasoning_content') is not None:row['reasoning_hash']=digest(message['reasoning_content'])
        result.append(row)
    return result


def usage_summary(calls,started,input_bytes,memory=None,stats=None):
    """模型分析与独立摘要用量分开列示；未知用量不伪造为0。"""
    result={'billable':any(r.get('billable',True) for r in [*calls,*((memory or {}).get('summary_calls') or [])]),'rounds':calls,'round_count':len(calls),
            'elapsed_ms':round((time.monotonic()-started)*1000),'total_input_bytes':input_bytes,
            'summary_calls':(memory or {}).get('summary_calls',[]),'memory':{k:v for k,v in (memory or {}).items() if k!='summary_calls'}}
    for key in ('prompt_tokens','completion_tokens','total_tokens','prompt_cache_hit_tokens','prompt_cache_miss_tokens'):
        result[key]=sum(r[key] for r in calls) if calls and all(type(r.get(key)) is int for r in calls) else None
    result.update(stats or {})
    result['image_sends']=sum(r.get('image_count',0) for r in calls)
    result['expanded_input_bytes']=sum(r.get('expanded_input_bytes',r.get('input_bytes',0)) for r in calls)
    return result


def run(data,prepared,session,plan_id,invoke,check_permissions,*, ctx, dispatch, ports, config, history, memory):
    """原生工具循环；模型自然回答与已校验计划独立，任何失败都不会进入执行。"""
    started=time.monotonic();calls=[];input_bytes=0;tool_count=0;ids=set()
    model_text=ports.text
    frozen=prepared['prompt_snapshot']
    texts=config['prompts']
    stats={'input_limit_bytes':config['limits']['total_input_bytes'],'max_request_bytes':0,'tool_result_bytes':0,'request_sizes':[]}
    stats.update(provider=prepared['request']['provider'], model=prepared['request']['model'], compacted_bytes=0)
    # 跨任务仅自然问答作为引用资料；不伪造旧assistant工具消息/思考字段，避免供应商协议不完整。
    messages=initial(prepared['system'],prepared['scope'],history,prepared['question'],memory)
    if prepared.get('images'):messages[-1]['attachment_ids']=prepared['images']
    def permitted():
        """中途停止仍带回已发生用量，不因权限/租约变化丢失之前的计费回执。"""
        try:check_permissions()
        except DomainError as error:raise plan_provider.Failure('stopped',str(error),usage_summary(calls,started,input_bytes,memory,stats)) from None
    def emit(round_no,kind,payload):
        """复用不可变事件与租约，同一轮不重复收费；工具过程仅在审计层保存。"""
        try:
            return ports.append(session['id'],plan_id,round_no,kind,{'engine':VERSION,**payload},
                task_id=session.get('task_id'),owner_token=session.get('owner_token'))
        except DomainError as error:raise plan_provider.Failure('stopped',str(error),usage_summary(calls,started,input_bytes,memory,stats)) from None
    last_tool_error=None
    # 任务内保留可追溯的原始交付内容。重查同一组参数时不重新读取变化中的业务数据。
    delivered={}
    for round_no in range(1,MAX_CALLS+1):
        permitted()
        active_tools=prepared['tools_snapshot']['tools']
        outgoing,budget,length=task_budget.request(messages,active_tools,input_bytes,config)
        if budget['stage']!='normal' or length>task_budget.TECH_CONTEXT_BYTES or input_bytes+length>config['limits']['total_input_bytes']:
            savings=compact(messages,texts['working_index'])
            if savings:
                stats['compacted_bytes']+=savings
                outgoing,budget,length=task_budget.request(messages,active_tools,input_bytes,config)
        budget['max_request_bytes']=max(stats['max_request_bytes'],length)
        code=None
        if input_bytes+length>config['limits']['total_input_bytes']:code='task_input_limit'
        elif length>task_budget.TECH_CONTEXT_BYTES:code='request_safety_limit'
        elif time.monotonic()-started>MAX_ELAPSED_SECONDS-prepared['request']['timeout_seconds']:code='elapsed_limit'
        if code:
            stats['stop_reason']=code;stats['blocked_request_bytes']=length
            note={'task_input_limit':model_text('conversation.2019e4daf955', p0=f'{input_bytes}', p1=f'{length}', p2=f"{config['limits']['total_input_bytes']}"),
                  'request_safety_limit':model_text('conversation.82bd18c4f7b1', p0=f'{length}', p1=f'{task_budget.TECH_CONTEXT_BYTES}'),
                  'elapsed_limit':model_text('conversation.afa435bb78bb')}[code]
            if last_tool_error:note+='；最后校验原因：'+last_tool_error[:200]
            emit(round_no,'model_response',{'error_code':code,'message':note,'usage':{},'budget':budget})
            raise plan_provider.Failure(code,note,usage_summary(calls,started,input_bytes,memory,stats))
        request={**prepared['request'],'tools':active_tools}
        if 'title' in request:request['title']=bool(request['title'] and round_no==1)
        if not emit(round_no,'model_request',{'messages':audit_messages(outgoing),'wire_hash':digest(outgoing),'budget':budget,
                'question':prepared['question'],'request':request,
                'memory':memory,'prompt_version':{'id':frozen['version_id'],'hash':frozen['hash']},
                'tools_hash':digest(active_tools),'tools_snapshot_hash':prepared['tools_snapshot']['hash']}):
            raise plan_provider.Failure('unknown',model_text('conversation.f3fb60f122f2'),usage_summary(calls,started,input_bytes,memory,stats))
        input_bytes+=length
        stats['max_request_bytes']=max(stats['max_request_bytes'],length)
        stats['request_sizes'].append({'round_no':round_no,'input_bytes':length,'cumulative_input_bytes':input_bytes,'stage':budget['stage']})
        model_input={'messages':outgoing,'tools':active_tools,'model_spec':request,
                     '_audit':dict(conversation_id=session['id'],task_id=session.get('task_id'),plan_id=plan_id,round_no=round_no)}
        if request.get('title'):model_input['title']=True
        try:wire,usage=invoke(data,model_input)
        except plan_provider.Failure as error:
            calls.append(error.usage or {'billable':True})
            emit(round_no,'model_response',{'error_code':error.code,'message':str(error),'usage':error.usage})
            raise plan_provider.Failure(error.code,str(error),usage_summary(calls,started,input_bytes,memory,stats)) from None
        calls.append({**usage,'round_no':round_no,'input_bytes':length,'cumulative_input_bytes':input_bytes});wire=deepcopy(wire)
        if not isinstance(wire,dict) or wire.get('role')!='assistant':raise plan_provider.Failure('invalid_output',model_text('conversation.60e4f4c7fe80'),usage_summary(calls,started,input_bytes,memory,stats))
        pending=wire.get('tool_calls') or []
        if ctx.plan is not None and pending:
            note=model_text('conversation.64ff6796a4ee')
            total=usage_summary(calls,started,input_bytes,memory,stats)
            emit(round_no,'model_response',{'error_code':'invalid_output','message':note,'usage':usage})
            raise plan_provider.Failure('invalid_output',note,total)
        if not pending:
            answer=wire.get('content')
            if not isinstance(answer,str) or not answer.strip():raise plan_provider.Failure('invalid_output',model_text('conversation.b59ed799b7cc'),usage_summary(calls,started,input_bytes,memory,stats))
            if (ctx.purpose=='daily' or prepared['conversation'].get('mode')=='proposal') and ctx.plan is None:
                emit(round_no,'model_response',{'response':{'type':'tool_progress','reply':answer},'usage':usage})
                messages.append(wire);messages.append({'role':'user','content':texts['plan_required']})
                continue
            emit(round_no,'model_response',{'final':True,'response':{'type':'reply','reply':answer},'usage':usage})
            state={'engine':VERSION,'question':prepared['question'],'answer':answer,'memory':{k:v for k,v in memory.items() if k!='summary_calls'}}
            result={'type':'propose_plan' if ctx.plan is not None else 'reply','reply':answer,'execution_status':'尚未执行','evidence_refs':[]}
            if ctx.plan is not None:result['plan']=ctx.plan
            return (ctx.plan if ctx.purpose=='daily' else result),usage_summary(calls,started,input_bytes,memory,stats),state
        emit(round_no,'model_response',{'response':{'type':'tool_calls','reply':wire.get('content',''),'calls':pending},'usage':usage})
        messages.append(wire);results=[];batch_bytes=0
        for call in pending:
            permitted();tool_count+=1;tool_started=time.monotonic()
            if tool_count>MAX_TOOL_CALLS or call.get('id') in ids:raise plan_provider.Failure('tool_limit',model_text('conversation.5f1aafd3a4c7'),usage_summary(calls,started,input_bytes,memory,stats))
            ids.add(call['id']);name=call['function']['name'];args=call['function']['arguments']
            before=(set(ctx.settings),set(ctx.evidence),set(ctx.observations),ctx.observe_checked)
            # 剩余额度必须能再次携带已有协议；资料分页边界不再绑定220KB单轮业务上限。
            ctx.output_budget=min(96000,max(0,config['limits']['total_input_bytes']-input_bytes-task_budget.size(messages)-task_budget.size(active_tools)-16000))
            arguments=None
            ctx.snapshot_versions={}
            try:
                arguments=plan_provider.json_object(args)
                key=digest([name,arguments])
                if key in delivered:
                    result,ctx.snapshot_versions=deepcopy(delivered[key])
                else:
                    result=dispatch(ctx,prepared['tools_snapshot'],name,arguments)
                size=len(dumps(result).encode('utf8'))
                if name!='submit_optimization_plan' and (size>ctx.output_budget or batch_bytes+size>160000):
                    ctx.settings,ctx.evidence,ctx.observations,ctx.observe_checked=before
                    result={'status':'budget_exceeded','reason_code':'delivery_budget','message':model_text('conversation.806dd6645f12'),'returned':0}
                elif (key not in delivered and name!='submit_optimization_plan' and result.get('status') in ('provided','partial','empty')
                      and not result.get('byte_limited') and not any(
                          item.get('result',{}).get('status') in ('error','budget_exceeded')
                          for field in ('queries','sections') for item in result.get(field,[]))):
                    delivered[key]=deepcopy((result,ctx.snapshot_versions))
                batch_bytes+=len(dumps(result).encode('utf8'))
            except DomainError as error:
                ctx.settings,ctx.evidence,ctx.observations,ctx.observe_checked=before
                result={'status':'error','message':str(error)}
                if name=='submit_optimization_plan':
                    result['repair']=ports.repair(ctx,arguments)
                    result['instruction']=texts['plan_repair']
            except (ValueError,TypeError,RecursionError):
                ctx.settings,ctx.evidence,ctx.observations,ctx.observe_checked=before
                result={'status':'error','message':model_text('conversation.687908a6bb43'),'instruction':texts['plan_repair']}
            except Exception:
                ctx.settings,ctx.evidence,ctx.observations,ctx.observe_checked=before
                result={'status':'error','message':model_text('conversation.0efd7476915c')}
            if result.get('status')=='error':last_tool_error=result.get('message')
            result=ports.render(result)
            result=task_budget.delivery(result,name,arguments,texts['tool_delivery'])
            stats['tool_result_bytes']+=task_budget.size(result)
            results.append({'snapshot_versions':ctx.snapshot_versions,'tool_call_id':call['id'],'name':name,'arguments':args,'result':result,
                'elapsed_ms':round((time.monotonic()-tool_started)*1000),'result_bytes':len(dumps(result).encode('utf8')),
                'activity':ports.activity(name,arguments,result)})
            messages.append({'role':'tool','tool_call_id':call['id'],'content':dumps(result)})
        emit(round_no,'data_response',{'tool_results':results})
        if ctx.plan is not None:
            # 校验方案已包含中文summary；直接形成成果，不再为收尾额外调用模型。
            answer=ctx.plan['summary']
            emit(round_no+1,'model_response',{'final':True,'response':{'type':'reply','reply':answer},'usage':{},'completion_source':'validated_plan_summary'})
            state={'engine':VERSION,'question':prepared['question'],'answer':answer,'memory':{k:v for k,v in memory.items() if k!='summary_calls'}}
            result={'type':'propose_plan','reply':answer,'execution_status':'尚未执行','evidence_refs':[],'plan':ctx.plan}
            return (ctx.plan if ctx.purpose=='daily' else result),usage_summary(calls,started,input_bytes,memory,stats),state
    note=model_text('conversation.80a8feaf699b', p0=str(MAX_CALLS))
    if last_tool_error:note+='；最后校验原因：'+last_tool_error[:200]
    total=usage_summary(calls,started,input_bytes,memory,stats)
    # 这只是本地结束事件，不登记model_request、不再收费；让主对话直接看到失败原因。
    emit(MAX_CALLS+1,'model_response',{'error_code':'tool_limit','message':note,'usage':{},'aggregate_usage':total})
    raise plan_provider.Failure('tool_limit',note,total)
