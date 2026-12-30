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
from services.inbound.sync import InboundBusy, sync
from services.incident_center.business import sync_result


def run(deep):
    failures = 0
    for shop in get_all_active_shops():
        shop_id = shop['id']
        scope = (shop['credential_group_id'], shop['region'], shop['seller_id'])
        try:
            # 近期任务遇忙让行。完整同步含额外装箱检查，应等同店近期任务释放锁。
            result = sync(shop_id, (sync_listings_to_db, _auto_sync_products), deep=deep,
                          wait_seconds=90 if deep else 0)
            print(f"[{_now_str()}] 入库同步 shop={shop_id} updated={result['updated']} "
                  f"errors={len(result['errors'])} remaining={result['remaining']} "
                  f"listing_warnings={result['listing_warnings']}")
            failures += len(result['errors'])
        except InboundBusy:
            print(f"[{_now_str()}] 入库同步 shop={shop_id} 同店任务占用，本轮未执行")
            if not deep:
                continue
            # 完整同步等候超时不能由近期任务代替，明确记录尚未补查。
            failures += 1
            continue
        except Exception as exc:
            failures += 1
            print(f"[{_now_str()}] 入库同步 shop={shop_id} 失败 {type(exc).__name__}")
            sync_result('inbound', 'full' if deep else 'recent', '入库同步未完成', shop_id,
                        True, market=shop['marketplace_id'], scope=scope, error=exc)
            continue
        if not result['remaining']:
            sync_result('inbound', 'full' if deep else 'recent', '入库同步未完成', shop_id,
                        bool(result['errors']), market=shop['marketplace_id'], scope=scope,
                        qty=len(result['errors']))
        if result['listing_warnings']:
            print(f"[{_now_str()}] shop={shop_id} 部分商品待 Listing 同步补充")
    return int(bool(failures))


if __name__ == '__main__':
    if len(sys.argv) != 2 or sys.argv[1] not in ('--30min', '--6h'):
        sys.exit('用法: python scripts/cron/inbound.py --30min|--6h')
    sys.exit(run(sys.argv[1] == '--6h'))
