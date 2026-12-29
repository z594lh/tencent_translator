"""跨入口异常标识和白名单。不得采集请求正文、异常文本、堆栈局部变量。"""
import hashlib
import json
import os
from pathlib import Path
import re
import traceback

LEVELS = ('critical', 'warning', 'info')
STATES = ('open', 'working', 'resolved', 'ignored')
FIELDS = {'task', 'run_id', 'job_id', 'managed_id', 'sku', 'asin', 'day', 'qty', 'source', 'amount',
          'method', 'endpoint', 'status', 'exit_code', 'reason', 'stage', 'order_id',
          'item_price', 'discount', 'currency', 'transaction_id', 'adjustment'}


def digest(*parts):
    return hashlib.sha256(json.dumps(parts, default=str, ensure_ascii=True).encode()).hexdigest()


def context(fields, error=None):
    data = {}
    for key in FIELDS:
        value = fields.get(key)
        if value is not None and re.fullmatch(r'[\w.:/@+ -]{1,100}', str(value)):
            data[key] = str(value)
    run = os.getenv('ERP_CRON_RUN_ID', '')
    if run.isdecimal():
        data.setdefault('run_id', run[:20])
    if error is not None:
        data['error'] = type(error).__name__[:64]
        frames = traceback.extract_tb(error.__traceback__, limit=-6)
        data['location'] = ' ← '.join(f'{Path(f.filename).name}:{f.lineno} {f.name}' for f in frames)
    return data
