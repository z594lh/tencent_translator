#!/usr/bin/env python3
"""
下载已完成广告报告 + 写入 amazon_ads_raw_reports

用法:
    python scripts/cron/ads_download.py                      下载昨日待处理报告
    python scripts/cron/ads_download.py --date 2026-06-20   指定日期
    python scripts/cron/ads_download.py --start ... --end ...  日期范围
    python scripts/cron/ads_download.py --force              强制重建（先删后插）

定时: 建议每 10 分钟执行
      crontab: */10 * * * * cd /path && python scripts/cron/ads_download.py >> log/ads_download.log 2>&1
"""
import os, sys, argparse, time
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
        print(f"[{_now_str()}] [AdsDownload] no shops")
        return

    for shop in shops:
        sid = shop['id']
        name = shop.get('shop_name', f'Shop#{sid}')
        print(f"[{_now_str()}] [AdsDownload] shop={name} date={date_str} force={force_refresh}")

        reports.retry_expired(sid, reuse_client=True)

        # 2. 下载已完成的报告
        result = reports.download_ads_reports(sid, date_str, force_refresh=force_refresh)
        print(f"  downloaded={len(result['downloaded'])} pending={len(result['pending'])} errors={len(result['errors'])}")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='广告报告下载')
    parser.add_argument('--shop', type=int, default=None)
    parser.add_argument('--date', type=str, default=None, help='YYYY-MM-DD (默认昨天)')
    parser.add_argument('--start', type=str, default=None)
    parser.add_argument('--end', type=str, default=None)
    parser.add_argument('--force', action='store_true', help='强制重建（先删旧数据再写入）')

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
