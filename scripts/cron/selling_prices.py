#!/usr/bin/env python3
"""利润售价资料同步。由run_task.py --task selling_prices统一加锁审计，每小时运行。"""
import os
import sys
import argparse

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, PROJECT_ROOT)
from dotenv import load_dotenv
load_dotenv(os.path.join(PROJECT_ROOT, '.env'), override=True)

from services.selling_prices import sync
from services.shops.repository import get_all_active_shops
from services.incident_center.business import sync_result


def run(shop_id=None):
    failed = False
    for shop in get_all_active_shops():
        if shop_id is not None and shop['id'] != shop_id:
            continue
        try:
            result = sync(shop['id'])
            print(result, flush=True)
            if result.get('status') == 'ready':
                sync_result('prices','sync','成交价同步失败',shop['id'],False,market=shop.get('marketplace_id'),
                            scope=(shop.get('credential_group_id'),shop.get('region'),shop.get('seller_id')))
        except Exception as exc:
            sync_result('prices','sync','成交价同步失败',shop['id'],True,market=shop.get('marketplace_id'),error=exc,
                        scope=(shop.get('credential_group_id'),shop.get('region'),shop.get('seller_id')))
            failed = True
            print({'shop_id':shop['id'], 'status':'failed', 'reason':str(exc)}, flush=True)
    return 1 if failed else 0


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='采集利润计算所需的报价与活动快照')
    parser.add_argument('--shop-id', type=int)
    sys.exit(run(parser.parse_args().shop_id))
