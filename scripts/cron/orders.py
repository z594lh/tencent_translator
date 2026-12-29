#!/usr/bin/env python3
"""
订单同步
  用法: python scripts/cron/orders.py --recent    近期24h（每15分钟）
        python scripts/cron/orders.py --week      本周7d（每3小时）
        python scripts/cron/orders.py --month     本月30d（每6小时，仅列表）
"""
import os
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from dotenv import load_dotenv
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
load_dotenv(os.path.join(PROJECT_ROOT, '.env'), override=True)

from services.orders.scheduled import run_recent, run_week, run_month


if __name__ == '__main__':
    if len(sys.argv) < 2:
        print("用法: python scripts/cron/orders.py --recent|--week|--month")
        sys.exit(1)
    mode = sys.argv[1]
    if mode == '--recent':
        run_recent()
    elif mode == '--week':
        run_week()
    elif mode == '--month':
        run_month()
    else:
        print(f"未知模式: {mode}，请使用 --recent / --week / --month")
        sys.exit(1)
