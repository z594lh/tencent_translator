#!/usr/bin/env python3
"""
Amazon Product Fees 定时同步（每天执行一次，凌晨4点）

传固定 $10 参考价调 API，拿到 ReferralFee 金额反除得佣金比例，
连同 FBA 配送费写入 amazon_product_fees 缓存表。佣金比例与售价无关，通用。
"""
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, PROJECT_ROOT)
from dotenv import load_dotenv
load_dotenv(os.path.join(PROJECT_ROOT, '.env'), override=True)

from services.costing.product_fees import run


if __name__ == "__main__":
    run()
