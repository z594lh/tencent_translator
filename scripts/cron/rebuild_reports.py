#!/usr/bin/env python3
"""
重算已有经营日报及 SKU，处理广告日报重建。未生成的经营日期留给 reports。

用法:
    python scripts/cron/rebuild_reports.py

定时: 每半小时通过 run_task.py --task rebuild_reports 执行。
"""
import os, sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, PROJECT_ROOT)
from dotenv import load_dotenv
load_dotenv(os.path.join(PROJECT_ROOT, '.env'), override=True)

from services.business_reports.rebuild import run


if __name__ == '__main__':
    sys.exit(run())
