"""提示词配置目录及免费预览，模型请求只依赖已发布配置。"""
import json
from services.ai.prompts import language
from core.validation import DomainError
from services.ai.prompts.prompt_settings import FIELDS, validate, snapshot, system


def listing():
    """配置页返回实际生效内容、默认值与各触发说明，不查询经营数据。"""
    categories={'working_index':'budget','summary_system':'summary','summary_prefix':'summary',
                'budget_normal':'budget','budget_warning':'budget','budget_urgent':'budget','tool_delivery':'budget',
                'plan_repair':'validation','plan_required':'validation'}
    fields=[{'key':key,'label':label,'trigger':trigger,'help':help_text,'default':value,'section':'prompts',
             'category':'external' if key.startswith('external_') else 'assistant' if key.startswith('assistant_') else categories.get(key,'task'),'variables':[]} for key,label,trigger,help_text,value in FIELDS]
    from services.ai.tools.specs import definitions
    tool_defaults={value['description'].key:name for name,value in definitions().items() if isinstance(value['description'],language.ConfiguredText)}
    fields.extend({**row,'section':'language','tool_name':tool_defaults.get(row['key']),
                   'trigger':row.get('trigger') or '、'.join(row['locations']),
                   'help':'本项只调整文字，不改变发送时机、参数结构、状态判断或业务校验。模板变量必须完整保留。'} for row in language.CATALOG)
    return {**snapshot(),'fields':fields,
            'note':'通用AI对话与托管共用。保存生成不可变发布版本，在任务开始准备时固定；进行中的任务不受影响。工具说明另在AI工具管理。旧草稿和旧发布版本保留。'}


def preview(body):
    """用待保存文本生成实际请求结构示例；不收费、不取经营数据、不创建会话。"""
    if not isinstance(body,dict) or set(body)!={'config','mode'} or body['mode'] not in ('general','discussion','compare','vision','guidance','proposal','daily','daily_guided','summary'):
        raise DomainError('请选择讨论、方案、每日或摘要预览',422)
    config=validate(body['config']);values=config['prompts'];mode=body['mode'];frozen={'config':config}
    from services.ai.tools import catalog
    from services.ai.core.codec import dumps
    daily=mode in ('daily','daily_guided')
    plan=daily or mode=='proposal'
    scene='daily' if daily else mode if mode in ('proposal','guidance') else 'discussion'
    if mode=='summary':messages=[{'role':'system','content':values['summary_system']},{'role':'user','content':json.dumps({'previous_summary':None,'dialogue':[{'role':'user','content':'此前自然问题示例'},{'role':'assistant','content':'此前自然回答示例'}]},ensure_ascii=False)}]
    else:
        from services.ai import tools
        history=[{'role':'user','content':values['summary_prefix']+'\n已生成的历史摘要示例'},
                 {'role':'user','content':'昨日为什么保持观察？'},{'role':'assistant','content':'当时数据不足，建议继续观察。'}]
        product={'asin':'示例ASIN','shop_id':'示例店铺'}
        scope={'identity':{} if scene=='discussion' else product,'time':{'report_end':'示例报表截止日'}}
        if not daily:
            count=0 if mode=='general' else 2 if mode=='compare' else 1
            scope['products']=[{**product,'product_id':str(i+1),'asin':'示例ASIN'+str(i+1)} for i in range(count)]
            if mode!='guidance':config['limits']=config['assistant_limits']
        from services.ai.core.prefix import initial
        messages=initial(system(frozen,scene,compare=mode=='compare',images=mode=='vision',guided=mode=='daily_guided'),
                         scope,history,values['daily_question'] if daily else '用户实际输入的自然问题（示例，不会发送）')
        if mode=='vision':messages[-1]['attachment_ids']=['示例图片']
        with language.bind(config):toolset=tools.snapshot(allow_plan=plan)
        if not plan:catalog.discussion(toolset,[r['product_id'] for r in scope['products']],values['assistant_target'])
        from services.ai.core import budget as task_budget
        messages,_,_=task_budget.request(messages,toolset['tools'],0,config)
    from services.ai.providers import registry
    from services.ai.providers.contracts import Failure
    route='summary' if mode=='summary' else 'personal' if scene=='discussion' else scene
    try:
        model=registry.resolve(route,stream=not daily and mode!='summary',images=mode=='vision')
    except Failure as error:
        raise DomainError(str(error),422) from None
    return {'model':model,'messages':messages,'tools':toolset['tools'] if mode!='summary' else [],
            'later_messages':([{'when':'尚未提交计划','role':'user','content':values['plan_required']}] if plan else [])+[
                {'when':key,'role':'tool' if key in ('plan_repair','tool_delivery','working_index') else 'user','content':values[key]}
                for key in ('budget_normal','budget_warning','budget_urgent','plan_repair','tool_delivery','working_index')] if mode!='summary' else [],
            'configured_language':[{'key':row['key'],'category':row['category'],'template':config['language'][row['key']],
                                    'variables':row['variables'],'locations':row['locations']} for row in language.CATALOG],
            'note':'免费预览，不调用模型。任务固定一份文字与工具快照；资料解释、Schema说明和错误模板均可配置，动态数值与业务原文不在模板中编辑。'}
