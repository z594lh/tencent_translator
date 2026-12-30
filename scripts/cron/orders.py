#!/usr/bin/env python3
"""保留现有任务参数、调度入口和互斥组。"""
import os
import sys
from dotenv import load_dotenv

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)
load_dotenv(os.path.join(ROOT,'.env'),override=True)

from services.orders.scheduled import run


if __name__ == '__main__':
    if len(sys.argv)!=2 or sys.argv[1] not in ('--recent','--week','--month'):
        sys.exit('用法: orders.py --recent|--week|--month')
    sys.exit(run(sys.argv[1][2:]))
