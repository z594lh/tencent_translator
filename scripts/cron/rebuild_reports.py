#!/usr/bin/env python3
"""
消化日报重建任务 (report_rebuild_tasks)

用法:
    python scripts/cron/rebuild_reports.py

定时: 建议每小时执行
      crontab: 30 * * * * cd /path && python scripts/cron/rebuild_reports.py >> log/rebuild_reports.log 2>&1
"""
import os, sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, PROJECT_ROOT)
from dotenv import load_dotenv
load_dotenv(os.path.join(PROJECT_ROOT, '.env'), override=True)

from services.business_reports.rebuild import run


if __name__ == '__main__':
    sys.exit(run())
