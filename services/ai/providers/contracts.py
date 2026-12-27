"""模型边界。消息、工具和结果均使用 ERP 内部结构，厂商协议不跨任务传播。"""
from dataclasses import dataclass
from typing import Protocol
import json

@dataclass(frozen=True)
class Capabilities:
    tools: bool
    images: bool
    streaming: bool
    title: bool = False


class Adapter(Protocol):
    PROVIDER: str
    VERSION: str
    capabilities: Capabilities

    def request_spec(self, summary: bool = False) -> dict: ...
    def create_client(self): ...
    def generate(self, client, prepared: dict) -> tuple[dict, dict]: ...


class Failure(Exception):
    """可公开的请求类别及实际用量；不把网络未知误判为未收费。"""
    def __init__(self,code,message,usage=None):
        """保存脱敏消息和已知回执，不保存请求凭据。"""
        super().__init__(message);self.code=code;self.usage=usage
        info=usage or {}
        status=info.get('http_status')
        self.category=code
        if code=='http_error':
            self.category={401:'authentication',403:'permission',429:'rate_limit'}.get(status,
                'server_error' if isinstance(status,int) and status>=500 else 'http_error')
        elif code=='incomplete_output':
            self.category=info.get('stop_kind') or code
        if usage is not None:
            usage['error_category']=self.category


def output_limited(usage):
    """只允许明确的输出截断进入分批补试，旧版回执只识别确切的截断值。"""
    return isinstance(usage,dict) and usage.get('stop_kind',
        'output_limit' if usage.get('finish_reason') in ('length','max_tokens') else None)=='output_limit'


def json_object(text):
    """仅解析工具参数；拒绝重复键、非标准数字和对象外多余内容。"""
    def unique(rows):
        """同名参数不能被后面的键覆盖。"""
        value={}
        for key,item in rows:
            if key in value:raise ValueError('重复参数')
            value[key]=item
        return value
    def invalid(_):
        """拒绝NaN/Infinity，金额仍使用业务校验器。"""
        raise ValueError('非标准数值')
    value=json.loads(text,object_pairs_hook=unique,parse_constant=invalid)
    if not isinstance(value,dict):raise ValueError('参数不是对象')
    return value
