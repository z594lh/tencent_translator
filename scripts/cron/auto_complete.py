#!/usr/bin/env python3
"""
自动完结超期订单（每天凌晨1:30）
进货单/货代运单创建10天后仍为初始状态，自动变更为已完成并入账
"""
import os
import sys
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, PROJECT_ROOT)
from dotenv import load_dotenv
load_dotenv(os.path.join(PROJECT_ROOT, '.env'), override=True)

from core.time import local_timestamp as _now_str
from services.accounting.completion import complete_overdue


def run():
    counts = complete_overdue()
    print(f"[{_now_str()}] [Cron] 已完结进货单 {counts['purchase_order']} 条，运单 {counts['logistics_waybill']} 条")


if __name__ == '__main__':
    run()
