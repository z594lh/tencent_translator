"""所有人工确认入口共用的时效和审批条件。"""
from datetime import timedelta
from services.ai.actions import registry, policy
from services.ai.prompts.language import text
from services.listing_performance.common import DomainError

REQUIRED = {'ai_approvals:view', 'ai_approvals:approve', 'ai_chat:execute'}
TTL_HOURS = 24


def timing(completed, now):
    elapsed = (now - completed).total_seconds()
    level = ('expired' if elapsed >= TTL_HOURS * 3600 else
             'old' if elapsed >= 43200 else 'stale' if elapsed > 7200 else 'fresh')
    return {'age_seconds':max(0, int(elapsed)), 'freshness':level,
            'expires_at':completed + timedelta(hours=TTL_HOURS), 'server_now':now}


def can_approve(codes, daily):
    return REQUIRED <= codes and ('ai_operations:manage' if daily else 'ai_chat:use') in codes


def invalid(action, policies, daily, codes, reason, newer, conflict):
    if not registry.supports(action):
        return text('confirmations.44b24b138178')
    if daily and action.get('approval')!='confirm':
        return '自动执行项不接受人工重复提交'
    if conflict:
        return text('confirmations.487ec8074859')
    if newer:
        return text('confirmations.7ac9b187a428')
    return reason or policy.invalid(action,policies,daily,codes)


def validate(body, current, selected, bulk):
    """时效从生成完成计算，审批时重新检查，浏览器不能自报风险。"""
    if body['decision'] == 'reject':
        return
    stale = current['freshness'] != 'fresh'
    high = any(registry.ACTIONS[a['kind']].risk == '高' for a in selected)
    if bulk and (stale or high):
        raise DomainError('超过两小时或高风险行动请在详情中单独确认',409)
    if stale and body.get('stale_ack') is not True:
        raise DomainError('方案已超过两小时，请刷新并确认时效风险',409)
    if high and len(selected) > 1:
        raise DomainError('高风险行动需要逐项确认',409)


def reason(body):
    value = body.get('reason','')
    if (not isinstance(value,str) or len(value)>300 or any(ord(c)<32 and c not in '\n\t' for c in value)
            or (value and body['decision']!='reject') or type(body.get('stale_ack',False)) is not bool):
        raise DomainError('请检查拒绝原因或时效确认，原因最多300字')
    return value.strip()
