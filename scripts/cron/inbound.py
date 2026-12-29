#!/usr/bin/env python3
"""
入库计划同步
  用法: python scripts/cron/inbound.py --30min    每30分钟
        python scripts/cron/inbound.py --6h       每6小时
"""
import os
import sys
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, PROJECT_ROOT)
from dotenv import load_dotenv
load_dotenv(os.path.join(PROJECT_ROOT, '.env'), override=True)

from core.time import local_timestamp as _now_str
from services.shops.repository import get_all_active_shops
from services.listings.repository import sync_listings_to_db
from services.listings.sync import _auto_sync_products
from services.inbound.sync import sync


def run(deep):
    failures = 0
    for shop in get_all_active_shops():
        shop_id = shop['id']
        try:
            result = sync(shop_id, (sync_listings_to_db, _auto_sync_products), deep=deep)
            print(f"[{_now_str()}] 入库同步 shop={shop_id} {result}")
            failures += len(result['errors'])
        except Exception as exc:
            failures += 1
            print(f"[{_now_str()}] 入库同步 shop={shop_id} 失败 {type(exc).__name__}")
    return int(bool(failures))


if __name__ == '__main__':
    if len(sys.argv) != 2 or sys.argv[1] not in ('--30min', '--6h'):
        sys.exit('用法: python scripts/cron/inbound.py --30min|--6h')
    sys.exit(run(sys.argv[1] == '--6h'))
