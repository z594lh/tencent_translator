"""原生工具调用任务；长期上下文仅问答，工具数据只在本任务循环内回传。"""
from services.ai import database
from services.ai.approvals import feedback
from services.listing_performance.common import DomainError
from services.ai.prompts.language import text as model_text
from services.ai.prompts import language

from services.ai.core import agent
from services.ai.core.agent import MAX_CALLS, VERSION, audit_messages, usage_summary
from services.ai.providers import registry as models
from services.ai.memory import history as natural_history
from services.ai.conversations import conversation_store as store
from services.ai import tools
from services.ai.tools import tool_activity
from services.ai.prompts import prompt_settings
from services.ai.tools.planning import repair_hint


class ToolContext:
    """本任务的可核实证据、候选对象及唯一方案；不会写入后续聊天记忆。"""
    def __init__(self,data,session,purpose):
        """固定同一次本地来源，防止工具之间日期/账户漂移。"""
        self.data=data;self.session=session;self.purpose=purpose
        self.pack={'products':data['content']['listing']};self.settings=set();self.evidence=set()
        self.observations=set();self.observe_checked=False;self.plan=None;self.plan_input_hash=None

    def capture(self,value):
        """仅将实际返回给模型的证据引用计入已读集合，不接受模型自造引用。"""
        if isinstance(value,list):
            for row in value:self.capture(row)
        elif isinstance(value,dict):
            for key,row in value.items():
                if key in ('evidence_id','evidence_ref','ref') and isinstance(row,str) and row in self.data['evidence']:self.evidence.add(row)
                elif key=='evidence_refs' and isinstance(row,list):self.evidence.update(r for r in row if isinstance(r,str) and r in self.data['evidence'])
                self.capture(row)


def prepare_human(data,session,question,mode='discussion',prompt_snapshot=None,*,request=None,compare=False,images=False):
    """人工自然问题仅绑定工具、身份和会话；不预加载报表/Listing/关键词资料。"""
    frozen=prompt_snapshot or data.get('text_snapshot') or prompt_settings.snapshot()
    with language.bind(frozen['config']):enabled=tools.snapshot(allow_plan=mode!='discussion')
    request=request or models.resolve('daily' if session.get('purpose')=='daily' else 'proposal' if mode=='proposal' else 'personal')
    scene='guidance' if request['scene']=='guidance' else mode
    return {'system':prompt_settings.system(frozen,scene,compare=compare,images=images),'question':question,'prompt_snapshot':frozen,'tools_snapshot':enabled,'request':request,
            'scope':{key:data['content'][key] for key in ('identity','time')},
            'conversation':{'id':str(session['id']),'purpose':'chat','mode':mode,'protocol':VERSION,
                'generation':session.get('generation',1),'context_version':session['revision'],'max_calls':MAX_CALLS}}


def prepare(data,queue_task=None,*,request=None):
    """每日同样从一句自然任务开始，不再使用多场景话术或全量资料首包。"""
    session=store.open_session(data['content']['identity']);session['purpose']='daily'
    if queue_task:session.update(task_id=queue_task['id'],owner_token=queue_task['owner_token'])
    if queue_task and queue_task.get('trigger_source')=='scheduled':
        session['summary_retry_at']=queue_task.get('scheduled_at')
    frozen=data.get('text_snapshot') or prompt_settings.snapshot()
    prepared=prepare_human(data,session,frozen['config']['prompts']['daily_question'],'proposal',frozen,request=request)
    if session['revision']:
        with database.transaction() as cur:
            cur.execute("SELECT 1 FROM ai_chat_turns WHERE conversation_id=%s AND source='human' LIMIT 1",(session['id'],))
            if cur.fetchone():prepared['system']=prompt_settings.system(frozen,'daily',guided=True)
    if 'read_observations' not in prepared['tools_snapshot']['names']:
        raise DomainError(model_text('conversation.9e8f9a71729c'),422)
    prepared['conversation']['purpose']='daily'
    feedback.attach(prepared,store.scope(data['content']['identity'])[1],0)
    return prepared,session


@language.task_bound
def run(data,prepared,session,plan_id,invoke,check_permissions,dispatch=None):
    """业务入口只负责准备场景和读取已完成记忆，压缩由独立任务消费。"""
    frozen=prepared['prompt_snapshot']
    config=prompt_settings.validate(frozen['config'])
    if session.get('owner_user_id'):
        config['limits']=config['assistant_limits']
    history,memory=natural_history.context(session,None,check_permissions,frozen)
    ctx=ToolContext(data,session,prepared['conversation']['purpose'])
    ports=agent.Ports(store.append,model_text,language.external_tree,repair_hint,tool_activity.call_summary)
    return agent.run(data,prepared,session,plan_id,invoke,check_permissions,ctx=ctx,
                     dispatch=dispatch or tools.dispatch,ports=ports,config=config,history=history,memory=memory)
