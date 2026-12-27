"""唯一行动目录。模型只能选择已读对象，管理页面不能新增函数或放宽参数结构。"""
from dataclasses import dataclass
from services.listing_text_service import FIELDS
from services.ai.prompts.language import text


@dataclass(frozen=True)
class Action:
    name: str
    risk: str
    adapter: str
    parameters: tuple = ()
    daily: str = 'confirm'
    auto_allowed: bool = False

    @property
    def business(self):
        return 'amazon_listings:edit' if self.adapter == 'listing' else 'cpc:manage'


ACTIONS = {
    'listing_text_update': Action('修改 Listing 文案', '中', 'listing', (), 'auto', True),
    'listing_price_update': Action('修改普通价或企业价', '高', 'listing', (), 'auto', True),
    'ads_budget_update': Action('修改每日预算', '中', 'setting', (), 'auto', True),
    'ads_placement_update': Action('调整广告位加价', '中', 'setting', (), 'auto', True),
    'ads_bid_update': Action('调整默认、关键词或定向竞价', '中', 'setting', (), 'auto', True),
    'ads_negative_exact': Action('添加精准否定关键词', '中', 'negative', ('keyword',), auto_allowed=True),
    'ads_negative_phrase': Action('添加词组否定关键词', '高', 'negative', ('keyword',), auto_allowed=True),
    'ads_negative_product': Action('添加否定商品', '高', 'negative', ('asin',), auto_allowed=True),
    'ads_keyword_state': Action('暂停或启用关键词', '中', 'state', ('state',), auto_allowed=True),
    'ads_target_state': Action('暂停或启用定向', '中', 'state', ('state',), auto_allowed=True),
    'ads_group_state': Action('暂停或启用广告组', '高', 'state', ('state',), auto_allowed=True),
    'ads_campaign_state': Action('暂停或启用广告活动', '高', 'state', ('state',), auto_allowed=True),
    'ads_keyword_create': Action('新增关键词', '中', 'create', ('keyword','match','bid'), auto_allowed=True),
    'ads_target_create': Action('新增商品定向', '中', 'create', ('asin','bid'), auto_allowed=True),
    'ads_product_create': Action('添加推广商品', '高', 'create', ('sku',)),
    'ads_campaign_create': Action('创建暂停的广告活动及首组', '高', 'job',
        ('campaign','budget','group','bid','mode','target','match')),
    'ads_group_create': Action('创建暂停的广告组', '高', 'job', ('group','bid','mode','target','match')),
    'ads_strategy_update': Action('修改广告竞价策略', '高', 'strategy', ('strategy',)),
}
LEGACY = frozenset(k for k,v in ACTIONS.items() if not v.parameters)


def supports(action):
    kind, sub = action.get('kind'), action.get('subject') or {}
    if action.get('mode') != 'change' or kind not in ACTIONS:
        return False
    if kind == 'listing_text_update':
        return sub.get('field') in FIELDS
    if kind == 'listing_price_update':
        return sub.get('audience') in ('ALL', 'B2B')
    if kind == 'ads_placement_update':
        return sub.get('placement') in ('PLACEMENT_TOP','PLACEMENT_REST_OF_SEARCH','PLACEMENT_PRODUCT_PAGE')
    if kind == 'ads_bid_update':
        return sub.get('entity_type') in ('group','keyword','target')
    if kind in LEGACY:
        return True
    return action.get('adapter_version') == 1 and isinstance(action.get('params'),dict) and set(action['params']) == set(ACTIONS[kind].parameters)


def defaults(kind):
    spec = ACTIONS[kind]
    return dict(personal='confirm', daily=spec.daily, description=str(text('actions.'+kind)))


def report(action):
    """执行基线与复盘必须采用同一粒度。新建活动和组没有可比前值。"""
    kind,subject=action['kind'],action['subject']
    if kind=='ads_placement_update':
        return 'spCampaignsPlacement'
    if kind=='ads_budget_update' or (subject.get('scope')=='campaign' and kind!='ads_group_create'):
        return 'spCampaigns'
    if kind=='ads_bid_update' or subject.get('ad_group_id'):
        return 'spTargeting'
    return None
