#!/usr/bin/env python3
"""库存同步（每小时）"""
import os
import sys
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, PROJECT_ROOT)
from dotenv import load_dotenv
load_dotenv(os.path.join(PROJECT_ROOT, '.env'), override=True)

from core.time import local_timestamp as _now_str
from services.shops.repository import get_all_active_shops
import services.notifications.handlers


def run():
    from services.inventory.sync import sync
    failed = False
    shops = get_all_active_shops()
    if not shops:
        print(f"[{_now_str()}] [Cron] 没有启用的店铺，跳过库存同步")
        return

    print(f"[{_now_str()}] [Cron] 开始库存同步，共 {len(shops)} 个店铺...")
    for shop in shops:
        shop_name = shop.get('shop_name', f"shop_{shop['id']}")
        try:
            result = sync(shop_id=shop['id'])
            print(f"[{_now_str()}] [Cron] 店铺[{shop_name}] 库存同步完成: {result}")
            if result["missing_count"]:
                print(f"[Cron] 有 {result['missing_count']} 个当前或异常 SKU 未返回，需核对")
        except Exception as e:
            failed = True
            print(f"[{_now_str()}] [Cron] 店铺[{shop_name}] 库存同步异常: {e}")
    return int(failed)


if __name__ == '__main__':
    sys.exit(run())
