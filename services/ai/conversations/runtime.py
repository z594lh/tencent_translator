"""个人对话与托管指导共用的资料冻结、工具路由和流式调用。"""
from services.ai.conversations import conversation
from services.ai.approvals import feedback
from services.ai.plans import plans
from services.ai.prompts import prompt_settings
from services.ai import tools
from services.ai.tools import catalog
from services.listing_performance.common import DomainError
from . import streaming
from services.ai.providers import registry as models
from services.ai.tools.snapshots import ProductSnapshot
from services.ai.core.budget import size


def prepare(task,session,target,clock):
    payload=target['question_payload']
    rows=target['targets']
    mode=task['chat_mode']
    frozen=prompt_settings.snapshot()
    texts=frozen['config']['prompts']
    personal=bool(session.get('owner_user_id'))
    scene=('personal' if mode=='discussion' else 'proposal') if personal else 'guidance'
    request=models.resolve(scene,selection=payload.get('model_id') if personal else None,stream=True,images=bool(payload['images']),
        title=personal and session['revision']==0 and not session['title_locked'])
    if mode=='proposal':
        snapshot=plans.start_snapshot(rows[0],clock,frozen,request)
        pack,data=snapshot.pack,snapshot.data
    else:
        pack={}
        data={'content':{'listing':[],'identity':{},'time':clock},'text_snapshot':frozen,'evidence':{},'catalog':{}}
    session.update(purpose='chat',chat_mode=mode,task_id=task['id'],owner_token=task['owner_token'])
    question=payload['text'].strip() or texts['assistant_image_question']
    prepared=conversation.prepare_human(data,session,question,mode,frozen,request=request,
        compare=len(rows)>1,images=bool(payload['images']))
    prepared['images']=payload['images']
    selected=[{'product_id':str(r['product_id']),'shop_id':str(r['shop_id']),'shop':r['shop_name'],
               'marketplace_id':r['marketplace_id'],'asin':r['asin'],'sku':r['sku'],'name':r['product_name']} for r in rows]
    prepared['scope']['products']=selected
    if personal and mode=='proposal':
        feedback.attach(prepared,rows[0]['scope_key'],session['owner_user_id'])
    if not personal:
        prepared['scope']['identity']=rows[0]['identity']
    if mode=='discussion':
        catalog.discussion(prepared['tools_snapshot'], [r['product_id'] for r in selected], texts['assistant_target'])
    dispatch=router(target,clock,session,prepared) if mode=='discussion' else snapshot.dispatch
    return pack,data,prepared,dispatch


def router(target,clock,session,prepared):
    from services.ai.actions import policy
    from services.ai.prompts.language import bind
    rows={str(r['product_id']):r for r in target['targets']}
    with bind(prepared['prompt_snapshot']['config']):
        rules=policy.snapshot() if rows else None
    cache={}
    def dispatch(ctx,menu,name,args):
        if name not in menu['names'] or name=='read_chat_history' or not rows:
            return tools.dispatch(ctx,menu,name,args)
        query=dict(args)
        key=query.pop('product_id',None) if len(rows)>1 else next(iter(rows))
        if not isinstance(key,str) or key not in rows:
            raise DomainError(prepared['prompt_snapshot']['config']['prompts']['assistant_scope_error'],422)
        if key not in cache:
            cache[key]=ProductSnapshot(rows[key],clock,prepared['prompt_snapshot'])
        snapshot=cache[key]
        dataset=snapshot.ensure(name,menu['names'])
        dataset['action_policy']=rules
        current=conversation.ToolContext(dataset,session,'chat')
        current.snapshot=snapshot
        current.output_budget=ctx.output_budget
        result=tools.dispatch(current,menu,name,query)
        ctx.snapshot_versions=dict(snapshot.versions)
        return {**result,'product_id':key,'asin':rows[key]['asin'],'shop_id':str(rows[key]['shop_id'])}
    return dispatch


def streaming_invoke(task,prepared,invoke,expand_images):
    update=streaming.progress(task)
    def call(data,request):
        if request.get('summary'):return invoke(data,request)
        request=dict(request)
        if prepared['request']['stream']:
            request['progress']=update
        if prepared['images']:
            if not expand_images or prepared['request']['scene'] not in ('personal','proposal'):
                raise DomainError('当前会话不能使用个人附件',403)
            request['messages']=expand_images(request['messages'],task['actor_id'],prepared['images'])
        reply,usage=invoke(data,request)
        if prepared['images']:
            usage={**usage,'image_count':len(prepared['images']),'expanded_input_bytes':size(request['messages'])+size(request['tools'])}
        return reply,usage
    return call
