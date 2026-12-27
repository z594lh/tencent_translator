"""工具登记入口。展示名称仅供运营查看，模型说明来自配置目录。"""
from . import sales, logistics, advertising, inventory, competitors

DIRECTORY = {
    'get_asin_overview': ('商品', '商品基础资料 · 当前库存'),
    'read_listing': ('商品', 'Listing 详情'),
    'read_pricing': ('商品', '商品售价 · 利润参考'),
    'simulate_price': ('商品', '售价模拟'),
    'read_promotions': ('商品', '促销与成交价'),
    'read_business': ('经营', '经营日报 · 销售趋势'),
    'read_sku_profit': ('经营', 'SKU 利润与成本构成'),
    'read_advertising': ('广告', '广告汇总 · 广告活动 · 搜索词 · 投放对象 · 广告位'),
    'read_ad_actions': ('广告', '广告行动与否定规则'),
    'read_current_settings': ('广告', '投放与商品设置'),
    'read_ad_groups': ('广告', '广告组'),
    'read_storage_fees': ('库存', '仓储费 · 费用预估'),
    'read_inventory_history': ('库存', '历史库存与库龄'),
    'read_inbound_plans': ('物流', '入库计划'),
    'read_shipments': ('物流', '货件'),
    'read_headway': ('物流', '头程费用'),
    'read_competitors': ('竞品', '竞品信息'),
    'read_keywords': ('竞品', '关键词排名'),
    'read_keyword_history': ('竞品', '关键词历史排名'),
    'read_competitor_prices': ('竞品', '竞品价格趋势'),
    'get_operation_overview': ('综合', '综合概览'),
    'read_data_bundle': ('综合', '批量查询'),
    'read_operations': ('综合', '操作记录'),
    'read_observations': ('综合', '观察复盘'),
    'read_plan_history': ('综合', '历史方案'),
    'read_chat_history': ('综合', '会话历史'),
    'submit_optimization_plan': ('综合', '提交方案'),
}

QUERIES={
    'read_promotions':sales.query,
    'read_sku_profit':sales.query,
    'read_ad_groups':advertising.query,
    'read_inventory_history':inventory.query,
    'read_inbound_plans':logistics.query,
    'read_shipments':logistics.query,
    'read_headway':sales.query,
    'read_competitor_prices':competitors.query,
}
EXTRA_TOOLS=tuple(QUERIES)
