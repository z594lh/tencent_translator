"""审批详情、按方案独立提交、重新分析。平台写入只由已有执行队列完成。"""
import re
import pymysql

from services.ai import database
from services.ai.conversations import personal_access
from services.ai.core.codec import dumps
from services.ai.plans import confirmations
from services.ai.prompts import language, prompt_settings
from services.ai.tasks import chat_tasks
from services.ai.workspace import access, products
from core.validation import DomainError, positive_id
from . import rules


def read(actor, pid, source):
    pid=positive_id(pid,'方案')
    codes=access.authorize(actor,'ai_approvals:view')
    daily=source=='daily'
    if source not in ('personal','daily') or ('ai_operations:manage' if daily else 'ai_chat:use') not in codes:
        raise DomainError('无权查看该来源',403)
    with database.transaction() as cur:
        cur.execute("""SELECT t.conversation_id FROM ai_tasks t JOIN ai_conversations c ON c.id=t.conversation_id
            WHERE t.plan_id=%s AND t.task_type=%s AND t.status='completed'
            AND c.owner_user_id <=> %s""",(pid,'daily' if daily else 'chat',None if daily else actor))
        origin=cur.fetchone()
    if not origin:
        raise DomainError('方案不可用',404)
    if not daily:
        personal_access.require(actor,origin['conversation_id'])
    plan,task,session,target=confirmations.source(pid,daily)
    access.for_actor(actor).require(target['shop_id'])
    if not daily:
        if session['owner_user_id']!=actor:
            raise DomainError('无法读取他人方案',403)
        access.product(actor,target)
    if not any(a['mode']=='change' and (not daily or a.get('approval')=='confirm') for a in plan['result']['actions']):
        raise DomainError('该方案没有人工审批项',409)
    return codes,plan,task,session,target


def links(cur,actor,pid,codes):
    if 'ai_chat:use' not in codes:
        return []
    where,args=personal_access.scope_filter(actor,codes)
    cur.execute("""SELECT r.origin_plan_id,t.plan_id,t.status,t.id,t.conversation_id,
        IF(p.task_id IS NULL,'daily','personal') origin_source FROM ai_approval_rechecks r
        JOIN ai_plans p ON p.id=r.origin_plan_id
        JOIN ai_tasks t ON t.id=r.task_id JOIN ai_conversations c ON c.id=t.conversation_id
        WHERE (r.origin_plan_id=%s OR t.plan_id=%s) AND r.actor_id=%s AND """+where+
        " ORDER BY r.task_id DESC LIMIT 10",(pid,pid,actor,*args))
    rows=cur.fetchall()
    blocked=personal_access.invalid_accounts(cur,[r['conversation_id'] for r in rows])
    return [{k:str(v) if v is not None else None for k,v in row.items()}
            for row in rows if row['conversation_id'] not in blocked
            and (row['origin_source']!='daily' or 'ai_operations:manage' in codes)]


def detail(actor,pid,source):
    codes,plan,task,session,target=read(actor,pid,source)
    with database.transaction() as cur:
        related=links(cur,actor,pid,codes)
        state=confirmations.state(cur,plan,session,target,codes)
    refs={ref for a in plan['result']['actions'] for ref in a.get('evidence_refs',[])}
    return {'plan_id':plan['id'],'source':source,'product':products.public(target),
            'session_id':str(session['id']),'task_id':str(task['id']),'run_id':str(task['run_id']) if task['run_id'] else None,
            'completed_at':plan['completed_at'],'report_date':plan['report_date'],'result':plan['result'],
            'state':state,'worker_online':chat_tasks.health()['online'],'related':related,
            'can_recheck':rules.can_approve(codes,source=='daily') and 'ai_chat:use' in codes,
            'evidence':{k:v for k,v in plan['dataset'].get('evidence',{}).items() if k in refs}}


def recheck(actor,pid,body,enqueue):
    if not isinstance(body,dict) or body.get('confirm_ai') is not True or not re.fullmatch('[a-f0-9]{32}',str(body.get('request_token',''))):
        raise DomainError('需明确确认重新分析及可能产生的费用')
    codes,plan,_,_,target=read(actor,pid,body.get('source'))
    daily=body['source']=='daily'
    if not rules.can_approve(codes,daily):
        raise DomainError('缺少审批权限',403)
    access.product(actor,target)
    with database.transaction() as cur:
        decisions=confirmations.decisions(cur,pid)
    previous=[]
    for action in plan['result']['actions']:
        if action['mode']!='change' or (daily and action.get('approval')!='confirm'):
            continue
        decision=decisions.get(action['action_id']) or {}
        previous.append({'ref':action['ref'],'label':action['label'],'after':action.get('after'),
                         'decision':decision.get('decision'),'reason':decision.get('reason')})
    with language.bind(prompt_settings.snapshot()['config']):
        question=str(language.text('approvals.recheck',plan_id=plan['id']))
    context=dumps(previous)
    if len(question)+len(context)>3999:
        context=dumps([{'ref':a['ref'],'decision':a['decision']} for a in previous])
    return enqueue(actor,{'mode':'proposal','confirm_ai':True,'request_token':body['request_token'],
                            'product_ids':[str(target['product_id'])],'text':question+'\n'+context},
                      origin_plan_id=plan['id'])


def batch(actor, body, preview=False):
    if not isinstance(body,dict) or body.get('decision') not in ('execute','reject'):
        raise DomainError('批量操作无效')
    items=body.get('items')
    if not isinstance(items,list) or not 1<=len(items)<=20 or any(not isinstance(r,dict) for r in items):
        raise DomainError('每批请选择1至20个方案')
    ids=[positive_id(r.get('plan_id'),'方案') for r in items]
    if len(set(ids))!=len(ids):
        raise DomainError('同一方案请合并选择')
    if not preview and body.get('confirm') is not True:
        raise DomainError('请明确确认批量操作')
    results=[]
    for pid,row in zip(ids,items):
        source=row.get('source')
        daily=source=='daily'
        item={'plan_id':str(pid),'ok':False}
        try:
            if source not in ('personal','daily'):
                raise DomainError('来源无效')
            request={k:row.get(k) for k in ('action_ids','plan_hash','request_token')}
            request.update(confirm=True,decision=body['decision'],reason=body.get('reason',''))
            if preview:
                codes,plan,_,session,target=read(actor,pid,source)
                with database.transaction() as cur:
                    state=confirmations.state(cur,plan,session,target,codes)
                chosen=request['action_ids']
                available=[a['action_id'] for a in state['actions'] if a['can_confirm']]
                if (not isinstance(chosen,list) or not chosen or any(not isinstance(i,str) or i not in available for i in chosen)
                        or len(set(chosen))!=len(chosen) or state['plan_hash']!=request['plan_hash']):
                    raise DomainError('行动已变化或无权处理，请刷新',409)
                selected=[a for a in plan['result']['actions'] if a['action_id'] in chosen]
                rules.validate(request,state,selected,True)
                if body['decision']=='execute':
                    confirmations.validate_dependencies(plan,chosen,{a['action_id']:a for a in state['actions']})
                item.update(actions=selected,product=products.public(target))
            else:
                item['decision']=confirmations.decide(pid,request,actor,daily,bulk=True)
            item['ok']=True
        except DomainError as error:
            item['error']=str(error)
        except pymysql.MySQLError:
            item['error']='无法确认本项结果，请刷新核对审批记录，不要重复提交'
        results.append(item)
    return {'items':results}
