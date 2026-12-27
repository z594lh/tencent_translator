"""个人助手接口。每个入口独立核验登录人员和归属。"""
from services.ai.conversations import personal_access
from functools import wraps
from flask import Blueprint,request,Response
from blueprints.user_auth import login_required
from blueprints.ai_http import response, protected
from services.ai.conversations import conversation_queries
from services.ai.tasks import chat_tasks
from services.ai.plans import confirmations
from services.ai.memory import history as natural_history
from services.ai.tools import tool_activity
from services.ai import database
from services.ai.workspace import access
from services.ai_chat import sessions,queue,images,streaming
from services.listing_performance.common import DomainError,positive_id

ai_chat_bp=Blueprint('ai_chat',__name__,url_prefix='/api/ai-chat')


def endpoint(fn):
    @wraps(fn)
    @login_required
    def view(*args,**kwargs):
        try:
            actor=positive_id(request.current_user['id'],'用户')
            access.authorize(actor)
            data=fn(actor,*args,**kwargs)
            if isinstance(data,Response):return data
            return response({'status':'success','data':data})
        except DomainError as error:
            return response({'status':'error','message':str(error)},error.status)
        except Exception:
            return response({'status':'error','message':'助手暂不可用，请核对任务记录后再试'},503)
    return view


@ai_chat_bp.get('/sessions')
@endpoint
def directory(actor):
    return sessions.listing(actor,request.args)


@ai_chat_bp.patch('/sessions/<sid>')
@endpoint
def update_session(actor,sid):
    return sessions.change(actor,sid,request.get_json(silent=True))


@ai_chat_bp.post('/sessions/<sid>/summary-retry')
@endpoint
def retry_summary(actor,sid):
    from services.ai.memory.queue import retry
    return retry(actor,sid,request.get_json(silent=True))


@ai_chat_bp.post('/messages')
@endpoint
def submit(actor):
    return queue.send(actor,request.get_json(silent=True))


@ai_chat_bp.post('/images/complete')
@endpoint
def complete(actor):
    if request.mimetype!='application/octet-stream':raise DomainError('请刷新页面后重新选择图片',415)
    if not request.content_length or request.content_length>images.LIMIT:raise DomainError('图片超过8 MB',413)
    return images.save(actor,request.get_data(cache=False))


@ai_chat_bp.get('/images/<iid>')
@endpoint
def image(actor,iid):
    return Response(images.read(actor,iid,request.args.get('preview')=='1'),mimetype='image/jpeg',
                    headers={'Cache-Control':'private, no-store','X-Content-Type-Options':'nosniff'})


@ai_chat_bp.get('/tasks/<tid>/events')
@endpoint
def events(actor,tid):
    tid=positive_id(tid,'任务')
    rev=request.args.get('rev',-1,type=int)
    row=streaming.snapshot(actor,tid,rev)
    personal_access.require(actor,row['conversation_id'])
    # 同步 Web 进程不能为每个用户占用一个长连接，改由现有消息轮询读取增量。
    if not request.environ.get('wsgi.multithread') and 'gunicorn' in request.environ.get('SERVER_SOFTWARE','').lower():
        return Response(status=204,headers={'Cache-Control':'no-store'})
    return Response(streaming.events(actor,tid,rev),mimetype='text/event-stream',
                    headers={'Cache-Control':'no-store, no-transform','X-Accel-Buffering':'no'})


def authorize_record():
    """会话、任务及方案必须能追溯到本人会话，不能用托管编号打开私人接口。"""
    actor=request.current_user['id']
    values=request.view_args or {}
    decision=request.method=='POST' and 'plan_id' in values
    permission='ai_chat:execute' if decision else 'ai_chat:use'
    access.authorize(actor,permission)
    if 'session_id' in values:
        personal_access.require(actor,values['session_id'])
        return
    with database.transaction() as cur:
        if 'task_id' in values:
            cur.execute("SELECT conversation_id,task_type FROM ai_tasks WHERE id=%s AND task_type IN ('chat','execute')",
                        (positive_id(values['task_id'],'任务'),))
        else:
            cur.execute("""SELECT t.conversation_id,t.task_type FROM ai_plans p
                JOIN ai_tasks t ON t.id=p.task_id WHERE p.id=%s AND t.task_type='chat'""",
                        (positive_id(values['plan_id'],'方案'),))
        ref=cur.fetchone()
    if not ref:raise DomainError('任务不可用',404)
    personal_access.require(actor,ref['conversation_id'])
    if request.method=='POST' and ref['task_type']=='execute':
        access.authorize(actor,'ai_chat:execute')
    if 'plan_id' in values:
        _,_,_,target=confirmations.source(values['plan_id'])
        access.product(actor,target,permission)


record = protected(authorize_record)


def request_body():
    """限制方案确认或取消请求体大小，不接受浏览器提交的模型资料。"""
    if request.content_length is None or request.content_length > 8192:
        raise DomainError('操作请求为空或超过8KB')
    return request.get_json(silent=True)


@ai_chat_bp.get('/sessions/<session_id>/messages')
@record
def conversation_messages(session_id):
    """分页读取真实时间线，不调用AI或触发执行/平台回读。"""
    return conversation_queries.messages(session_id,request.args)


@ai_chat_bp.get('/sessions/<session_id>/messages/<message_id>')
@record
def conversation_original(session_id,message_id):
    """按所属会话查看完整原始资料，不开放任意磁盘文件读取。"""
    return conversation_queries.original(session_id,message_id)


@ai_chat_bp.get('/sessions/<session_id>/messages/<message_id>/rounds')
@record
def conversation_tool_rounds(session_id,message_id):
    """按所属原消息查看完整工具轮次，不调用AI，不受聊天消息页边界影响。"""
    return tool_activity.detail(session_id,message_id)


@ai_chat_bp.get('/sessions/<session_id>/memory')
@record
def conversation_memory(session_id):
    """只读已生成的会话摘要及覆盖范围，不触发收费压缩。"""
    session,_=conversation_queries.require_session(session_id)
    return natural_history.describe(session['id'])


@ai_chat_bp.get('/tasks/<task_id>')
@record
def chat_task_status(task_id):
    """只读后台任务阶段/回复，刷新不重试收费请求。"""
    return chat_tasks.get(task_id)


@ai_chat_bp.post('/tasks/<task_id>/cancel')
@record
def cancel_chat_task(task_id):
    """取消未开始问题或停止后续调用，不撤回已产生费用和响应。"""
    if request_body()!={}:raise DomainError('取消任务不接受其他参数')
    return chat_tasks.cancel(task_id,request.current_user['id'])


@ai_chat_bp.get('/plans/<plan_id>/confirmation')
@record
def plan_confirmation(plan_id):
    """只读人工方案逐项确认/失效/真实执行状态，不调用平台。"""
    return confirmations.view(plan_id,request.current_user['id'])


@ai_chat_bp.post('/plans/<plan_id>/confirmation')
@record
def decide_plan_actions(plan_id):
    """原hash与行动编号的明确确认/拒绝，确认只入队，正式修改由独立消费者完成。"""
    return confirmations.decide(plan_id,request_body(),request.current_user['id']),202


@ai_chat_bp.get('/plans/<plan_id>/confirmation/executions')
@record
def confirmed_execution_records(plan_id):
    """只读人工确认对应的完整原执行记录，查看不触发提交或平台回读。"""
    return confirmations.records(plan_id)
