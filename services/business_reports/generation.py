"""
报表数据生成器

简介: 从业务表自动聚合生成四类核心报表 + 一键调度入口。

数据来源:
  - 商品收入：services.selling_prices 统一解析实际商品净额与待成交暂估价
  - 费用及内部成本：原财务明细、费用缓存与 profit_calculator
  - 广告费:                amazon_ads_raw_reports
  - 退款:                  统一财务账本已释放退款，按原购买日及商品归属

生成策略:
  - 幂等: INSERT ... ON DUPLICATE KEY UPDATE
  - 事务: 单店铺单周期一个事务
  - 日志: report_generation_log 记录每次耗时和结果
  - 时区: 美国站经营日使用 America/Los_Angeles，原始订单保留固定偏移

模块入口:
  - generate_yesterday_reports() — 手动重算最近十个已结束的站点日
  - generate_business_daily/weekly/monthly — 手动生成经营报表
  - generate_sku_profit — 手动生成 SKU 利润表
  - generate_inventory_turnover — 生成库存周转

成本计算 (2026-05-26 重构):
  所有 SKU 成本计算统一通过 profit_calculator:
    - get_unit_costs(cursor, seller_sku, exchange_rate) -> UnitCostBreakdown
    - calculate_profit(sales, qty, unit_costs, ad_cost, refund) -> ProfitResult
"""
from datetime import timedelta


from services.business_reports import calendar


# ==================== 1. 经营报表生成 ====================


# ==================== 2.5 SKU 销售数据汇总 ====================


# ==================== 3. 库存周转生成 ====================


# ==================== 4. 广告效果报表生成（新数据源: amazon_ads_raw_reports）====================


from services.business_reports.daily import generate_business_daily
from services.business_reports.sku_sales import generate_sku_sales
from services.business_reports.turnover import generate_inventory_turnover
from services.advertising.reports.daily import generate_advertising_daily

def generate_yesterday_reports():
    """
    一键生成全部定时报表（Cron 入口）

    简介: 生成最近10天日报 + SKU利润 + SKU销售汇总 + 库存周转 + 广告日报。

    详细:
      - 日报: 生成最近10天的经营日报 + 广告日报
      - SKU 利润: 与经营日报同步更新
      - SKU 销售汇总: 以最新日报为止日
      - 库存周转: 生成当前库存周转数据
      - 时区: 经营日期使用美国站太平洋时间，与 Amazon 数据时间一致
    """
    pdt_today = calendar.closed_day()+calendar.DAY
    results = {}

    for i in range(1, 11):
        report_date = (pdt_today - timedelta(days=i)).strftime('%Y-%m-%d')
        print(f"[Report] generate daily: {report_date}")
        results[f'business_daily_{report_date}'] = generate_business_daily(report_date)

    yesterday = (pdt_today - timedelta(days=1)).strftime('%Y-%m-%d')
    latest = results[f'business_daily_{yesterday}']
    results['sku_profit'] = dict(latest, affected_rows=latest['sku_rows'])
    results['sku_sales'] = generate_sku_sales(yesterday)
    results['inventory_turnover'] = generate_inventory_turnover()

    for i in range(1, 11):
        report_date = (pdt_today - timedelta(days=i)).strftime('%Y-%m-%d')
        results[f'advertising_daily_{report_date}'] = generate_advertising_daily(report_date)

    return results
