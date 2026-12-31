#!/usr/bin/env python3
"""
经营日报 + SKU利润 + 库存周转生成

用法:
    python scripts/cron/reports.py --daily                         最近10天
    python scripts/cron/reports.py --daily --start 2026-06-22 --end 2026-07-02  指定日期范围

定时: 北京时间每天 17:00 通过 run_task.py --task reports 执行。
"""
import os
import sys
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, PROJECT_ROOT)
from dotenv import load_dotenv
load_dotenv(os.path.join(PROJECT_ROOT, '.env'), override=True)

import argparse
from datetime import datetime, timedelta
from services.business_reports import calendar, changes
from services.amazon_finance import report_queue
from core.database import get_db_connection, transaction
from core.time import local_timestamp as _now_str


def run_daily(start=None, end=None):
    from services.business_reports.daily import generate_business_daily, generate_queued
    from services.business_reports.sku_sales import generate_sku_sales
    from services.business_reports.turnover import generate_inventory_turnover
    now_str = _now_str()
    today = calendar.closed_day()
    if bool(start) != bool(end) or (start and (start>end or calendar.as_day(end)>today)):
        raise ValueError('日期范围无效或美国站业务日尚未结束')

    if start and end:
        dates = []
        d = datetime.strptime(start, '%Y-%m-%d').date()
        e = datetime.strptime(end, '%Y-%m-%d').date()
        while d <= e:
            dates.append(d.strftime('%Y-%m-%d'))
            d += timedelta(days=1)
        print(f"[{now_str}] [Cron] 生成 {start} ~ {end} 日报, 共 {len(dates)} 天...")
    else:
        dates = [(today - timedelta(days=i)).strftime('%Y-%m-%d') for i in range(10)]
        print(f"[{now_str}] [Cron] 开始生成最近10天日报...")

    failures = 0
    recent, older_gaps = [], []
    processed = set()
    completed, failed = [], []
    if not start:
        db = get_db_connection()
        try:
            changes.inspect_history(db)
        except Exception as exc:
            db.rollback()
            failures += 1
            print(f'[经营] 历史巡检失败 {type(exc).__name__}')
        finally:
            db.close()
        try:
            with transaction() as cur:
                recent, older_gaps = report_queue.initial_work(cur, calendar.as_day(dates[-1]), today)
        except Exception as exc:
            failures += 1
            print(f'[经营] 首算待办读取失败，仍按常规窗口生成 {type(exc).__name__}')
    for report_date in dates:
        try:
            result = generate_business_daily(report_date)
            if result['shops_processed']:
                processed.update((sid, report_date) for sid in result['pricing_warnings'])
                print(f"[{now_str}] [Cron] 经营日报和SKU利润 {report_date} 已处理 {result['shops_processed']} 家店铺")
                for shop, pricing in result['pricing_warnings'].items():
                    if float(pricing.get('unassigned_refund', 0)):
                        print(f"[{now_str}] [Cron] {report_date} shop={shop} 已计入店铺、尚未归属 SKU 的退款 {pricing['unassigned_refund']}")
                    if pricing['sync_gap_estimates'] or pricing['catalog_estimates']:
                        print(f"[{now_str}] [Cron] {report_date} shop={shop} 取价暂估"
                              f"：同步缺口核对 {pricing['sync_gap_estimates']} 行，Listing 报价 {pricing['catalog_estimates']} 行")
                    fallbacks = pricing.get('price_fallbacks', {})
                    if fallbacks:
                        sample = '、'.join(f"{sku} ({','.join(info['reasons'])})"
                                           for sku, info in sorted(fallbacks.items())[:10])
                        print(f"[{now_str}] [Cron] {report_date} shop={shop} 商品价格待核实，"
                              f"已保留实际费用，{len(fallbacks)} 个 SKU 共 {sum(i['qty'] for i in fallbacks.values())} 件。{sample}")
                    missing = pricing['missing_prices']
                    if missing:
                        sku_sample = '、'.join(sorted(missing)[:10])
                        print(f"[{now_str}] [Cron] {report_date} shop={shop} 报表为部分数据"
                              f"：{len(missing)} 个 SKU 共 {sum(missing.values())} 件缺价，未计入销售额。SKU {sku_sample}")
            else:
                print(f"[{now_str}] [Cron] 经营日报 {report_date} 跳过：没有启用的店铺")
        except Exception as e:
            failures += 1
            print(f"[{now_str}] [Cron] 经营日报 {report_date} 异常: {e}")

    # 仅处理有来源变更的旧缺报，不扩大手动指定的日期范围。
    completed.extend(r for r in recent if (r['shop_id'], str(r['report_date'])) in processed)
    for row in older_gaps:
        try:
            result = generate_queued(row, published=False)
            if result['status'] == 'superseded':
                continue
            if result['status'] != 'success' or result['shops_processed'] != 1:
                raise RuntimeError('旧日补算未完成')
            completed.append(row)
            print(f"[经营] 历史首算 {row['report_date']} shop={row['shop_id']} 已处理")
        except Exception as exc:
            failed.append(row)
            failures += 1
            print(f"[经营] 历史首算 {row['report_date']} shop={row['shop_id']} 失败，保留待办 {type(exc).__name__}")

    refreshed = set()
    try:
        result = generate_sku_sales(today.strftime('%Y-%m-%d'))
        if result['status'] == 'success':
            refreshed.update(result['source_dates'])
        for shop, source_date in result['source_dates'].items():
            print(f"[{now_str}] [Cron] SKU销售汇总 shop={shop} 已处理，数据截至 {source_date}")
    except Exception as e:
        failures += 1
        print(f"[{now_str}] [Cron] SKU销售汇总异常: {e}")

    if completed or failed:
        try:
            with transaction(write=True) as cur:
                report_queue.finish_initial(cur, completed, failed, refreshed)
        except Exception as exc:
            failures += 1
            print(f'[经营] 首算待办确认失败 {type(exc).__name__}')

    try:
        generate_inventory_turnover()
    except Exception as e:
        failures += 1
        print(f"[{now_str}] [Cron] 库存周转异常: {e}")

    if failures:
        print(f"[{now_str}] [Cron] 处理结束，共 {failures} 项失败，见以上日期和原因")
    else:
        print(f"[{now_str}] [Cron] 报表任务处理完成")
    return int(bool(failures))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='经营日报+SKU利润生成')
    parser.add_argument('--daily', action='store_true')
    parser.add_argument('--start', type=str, default=None)
    parser.add_argument('--end', type=str, default=None)
    args = parser.parse_args()
    if not args.daily:
        print("用法: python scripts/cron/reports.py --daily [--start YYYY-MM-DD --end YYYY-MM-DD]")
        sys.exit(1)
    sys.exit(run_daily(start=args.start, end=args.end))
