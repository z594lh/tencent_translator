#!/usr/bin/env python3
"""
创建广告报告（仅创建+缓存，不等待不下载）

用法:
    python scripts/cron/ads_create.py                      创建昨日报告
    python scripts/cron/ads_create.py --date 2026-06-20    指定日期
    python scripts/cron/ads_create.py --start 2026-06-20 --end 2026-06-25  日期范围
    python scripts/cron/ads_create.py --force              强制重建（清除旧缓存）

定时: 建议北京时间每天 16:10 执行
      crontab: 10 16 * * * cd /path && python scripts/cron/ads_create.py >> log/ads_create.log 2>&1
"""
import os, sys, argparse
from datetime import datetime, timedelta

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, PROJECT_ROOT)
from dotenv import load_dotenv
load_dotenv(os.path.join(PROJECT_ROOT, '.env'), override=True)
from services.business_reports.calendar import closed_day
from core.time import local_timestamp as _now_str


from services.advertising.reports import service as reports


def run(shop_id=None, date_str=None, force_refresh=False):
    from services.shops.repository import get_all_active_shops

    shops = [{'id': shop_id}] if shop_id else get_all_active_shops()
    if not shops:
        print(f"[{_now_str()}] [AdsCreate] no shops")
        return

    for shop in shops:
        sid = shop['id']
        name = shop.get('shop_name', f'Shop#{sid}')
        print(f"[{_now_str()}] [AdsCreate] shop={name} date={date_str} force={force_refresh}")

        reports.retry_expired(sid, reuse_client=False)

        # 2. 创建目标日期的报告
        result = reports.create_ads_reports(sid, date_str, force_refresh=force_refresh)
        print(f"  created={len(result['created'])} skipped={len(result['skipped'])} errors={len(result['errors'])}")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='广告报告创建')
    parser.add_argument('--shop', type=int, default=None)
    parser.add_argument('--date', type=str, default=None, help='YYYY-MM-DD (默认昨天)')
    parser.add_argument('--start', type=str, default=None)
    parser.add_argument('--end', type=str, default=None)
    parser.add_argument('--force', action='store_true', help='强制重建')

    args = parser.parse_args()

    if args.start and args.end:
        start = datetime.strptime(args.start, "%Y-%m-%d")
        end = datetime.strptime(args.end, "%Y-%m-%d")
        d = start
        while d <= end:
            run(shop_id=args.shop, date_str=d.strftime("%Y-%m-%d"), force_refresh=args.force)
            d += timedelta(days=1)
    else:
        date_str = args.date or str(closed_day())
        run(shop_id=args.shop, date_str=date_str, force_refresh=args.force)
