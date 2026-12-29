"""原生工具任务的精简提示词配置；复用旧发布表，不覆盖旧草稿或恢复旧编译器。"""
from services.ai import database
import json
from copy import deepcopy
from pathlib import Path
from services.ai.prompts import language
import pymysql
from core.validation import DomainError, positive_id
from services.ai.core.codec import digest

SCHEMA='native-prompts-v1'
LIMIT_DEFAULTS={'total_input_bytes':2000000,'warn_percent':50,'urgent_percent':75}
CATALOG=json.loads(Path(__file__).with_name('prompt_catalog.json').read_text(encoding='utf-8'))
FIELDS=tuple((r['key'],r['label'],r['trigger'],r['help'],r['default']) for r in CATALOG['fields'])
ORIGINAL_KEYS=set(CATALOG['original_keys'])


def defaults():
    """返回独立默认配置，不引用或迁移旧多场景话术。"""
    return {'schema':SCHEMA,'prompts':{key:value for key,_,_,_,value in FIELDS},'language':language.defaults(),'limits':deepcopy(LIMIT_DEFAULTS)}


def validate(config):
    """校验纯文本与数值；旧版本仅补新增默认项，已停用的旧入口保留在原版本。"""
    if not isinstance(config,dict) or set(config)-{'schema','prompts','limits','language','assistant_limits'} or config.get('schema')!=SCHEMA:
        raise DomainError('不是当前精简提示词配置',422)
    values=config.get('prompts')
    if isinstance(values,dict):
        values={k:v for k,v in values.items() if k not in ('assistant_shop','summary_retry_question')}
    if not isinstance(values,dict) or not ORIGINAL_KEYS<=set(values) or set(values)-{r[0] for r in FIELDS}:raise DomainError('提示词字段缺失或包含未知项',422)
    for text in values.values():
        if not isinstance(text,str) or not text.strip() or len(text)>6000 or any(ord(c)<32 and c not in '\n\t' for c in text):
            raise DomainError('提示词不能为空、超过6000字符或含控制字符',422)
    result=deepcopy(config)
    result['prompts']={**defaults()['prompts'],**values}
    try:result['language']=language.validate(config.get('language',{}))
    except ValueError as error:raise DomainError(str(error),422) from None
    limits=result.setdefault('limits',deepcopy(LIMIT_DEFAULTS))
    if not isinstance(limits,dict) or set(limits)!=set(LIMIT_DEFAULTS) or any(type(v) is not int for v in limits.values()):raise DomainError('任务额度配置格式无效',422)
    if not 100000<=limits['total_input_bytes']<=20000000 or not 1<=limits['warn_percent']<limits['urgent_percent']<=99:raise DomainError('累计输入须为100000～20000000字节，提醒阈值须递增且介于1～99%',422)
    personal=result.setdefault('assistant_limits',deepcopy(limits))
    if (not isinstance(personal,dict) or set(personal)!=set(LIMIT_DEFAULTS)
            or any(type(v) is not int for v in personal.values())
            or not 100000<=personal['total_input_bytes']<=20000000
            or not 1<=personal['warn_percent']<personal['urgent_percent']<=99):
        raise DomainError('助手额度须为100000～20000000字节，提醒阈值须递增且介于1～99%',422)
    return result


def version(row):
    """读取不可变版本并验证原hash；旧格式仅保留，不启用旧资料首包。"""
    try:config=json.loads(row['config_json'])
    except (ValueError,TypeError):raise DomainError('提示词版本无法读取，未调用AI',503) from None
    if digest(config)!=row['config_hash']:raise DomainError('提示词版本hash不一致，未调用AI',503)
    if not isinstance(config,dict):raise DomainError('提示词版本结构无效，未调用AI',503)
    if config.get('schema')!=SCHEMA:return None
    result=validate(config)
    # 只升级旧版未定制的默认协议，原始发布记录及已冻结的任务不变。
    legacy = 'specs.read_ad_actions' not in config.get('language',{})
    for entry in language.CATALOG:
        key = entry['key']
        if legacy or key in ('facts.ac9d059e6f76','facts.bb6f5939a4ec'):
            if entry.get('previous_default')==result['language'][key]:
                result['language'][key]=entry['default']
    return result


def active(cur):
    """只读发布指针；首次访问不写默认值，旧草稿完整保留。"""
    cur.execute('SELECT revision,published_version_id,draft_json FROM ai_prompt_profiles WHERE id=1');profile=cur.fetchone() or {}
    config=None;row=None
    if profile.get('published_version_id'):
        cur.execute('SELECT * FROM ai_prompt_versions WHERE id=%s',(profile['published_version_id'],));row=cur.fetchone()
        if not row:raise DomainError('提示词发布版本缺失，未调用AI',503)
        config=version(row)
    return {'revision':profile.get('revision',0),'version_id':str(row['id']) if config else None,
            'config':config or validate(defaults()),'legacy_draft_preserved':bool(profile.get('draft_json')),
            'legacy_published_preserved':bool(row and config is None)}


def snapshot():
    """任务开始冻结全套提示词，之后发布不影响本任务或它的摘要调用。"""
    with database.transaction() as cur:result=active(cur)
    return {**result,'hash':digest(result['config'])}


def publish(body,actor):
    """CAS发布完整精简配置，旧draft_json不变；并发编辑必须刷新，历史版本从不覆盖。"""
    if not isinstance(body,dict) or set(body)!={'revision','config'} or type(body['revision']) is not int or body['revision']<0:
        raise DomainError('提示词保存参数无效',422)
    config=validate(body['config']);actor=positive_id(actor,'用户')
    try:
        with database.transaction(True) as cur:
            cur.execute('SELECT revision FROM ai_prompt_profiles WHERE id=1 FOR UPDATE');old=cur.fetchone()
            if (old['revision'] if old else 0)!=body['revision']:raise DomainError('提示词已被其他用户发布，请刷新后再保存',409)
            cur.execute('INSERT INTO ai_prompt_versions(config_json,config_hash,actor_id,created_at) VALUES(%s,%s,%s,UTC_TIMESTAMP(3))',
                        (json.dumps(config,ensure_ascii=False),digest(config),actor));vid=cur.lastrowid
            if old:cur.execute('UPDATE ai_prompt_profiles SET revision=revision+1,published_version_id=%s,updated_by=%s,updated_at=UTC_TIMESTAMP(3) WHERE id=1',(vid,actor))
            else:cur.execute('INSERT INTO ai_prompt_profiles(id,revision,published_version_id,updated_by,updated_at) VALUES(1,1,%s,%s,UTC_TIMESTAMP(3))',(vid,actor))
    except pymysql.IntegrityError:raise DomainError('提示词发布冲突，请刷新核对',409) from None


def history():
    """只读最近50个发布版本中的原生配置；恢复时复制内容再发布为新版本。"""
    with database.transaction() as cur:
        cur.execute('SELECT * FROM ai_prompt_versions ORDER BY id DESC LIMIT 51');rows=list(cur.fetchall())
    result=[]
    for row in rows[:50]:
        config=version(row)
        if config:result.append({'id':str(row['id']),'config':config,'hash':row['config_hash'],'actor_id':row['actor_id'],'created_at':row['created_at']})
    return {'list':result,'limited':len(rows)>50}


def system(frozen, mode, *, compare=False, images=False, guided=False):
    """运行和免费预览使用同一份文字顺序。"""
    values=frozen['config']['prompts']
    if mode=='guidance':
        keys=['system','operator_guidance','discussion']
    elif mode=='discussion':
        keys=['assistant_system','discussion']
        if compare:keys.append('assistant_compare')
    elif mode in ('proposal','daily'):
        keys=['system','proposal','plan_submission']
        if guided:keys.append('operator_daily')
    else:
        keys=['system']
    if images:keys.append('assistant_vision')
    return '\n\n'.join(values[key] for key in keys)
