"""Listing归属与人员绩效服务包，导入不启动线程或执行任务。

归属入口：ownership_service，SQL在ownership_repository；配置和共用验证在configuration/common。
人员查询只有三个模块：performance_service读取/汇总，breakdown_service负责SKU/每日排序分页，
order_counts补充真实已发货订单去重；没有生成事件、任务、旧订单利润重算或影子预览模块。
人员数据按当日历史负责人汇总原sku_profit，利润只求和，退款不再另扣。
店铺/SKU报表继续由原report_generator及既有cron生成，绩效不参与生成链路。
analysis_service独立保存关注清单/指标并读取当前负责SKU的经营历史做周期对比，
需独立分析权限；不按历史负责人裁剪经营分析，也不改变上述人员绩效口径。
analysis_export只读经营和自动广告资料生成带分析指导的单SKU Markdown，下载不收费。
AI 分析通过统一助手入口，商品申报由 listing_declaration 独立调用。
AI经营分析已统一接入ai_workspace通用ASIN对话；本目录保留经营资料查询与下载，不再维护一次性AI结果。
不执行建议；仍没有额外任务或报表生成模块。
"""
