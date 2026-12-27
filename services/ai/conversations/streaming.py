"""按当前租约合并发布可见的回答片段，不推送工具参数。"""
import time
from services.ai import database
from services.listing_performance.common import DomainError


def progress(task):
    last=0
    previous=None
    def update(text,force=False):
        nonlocal last,previous
        if previous == text or (not force and time.monotonic()-last<0.24):return
        with database.transaction(True) as cur:
            cur.execute("""UPDATE ai_tasks SET stream_text=%s,stream_rev=stream_rev+1
                WHERE id=%s AND owner_token=%s AND status='running' AND stop_requested=0 AND lease_until>UTC_TIMESTAMP(3)""",
                (text,task['id'],task['owner_token']))
            if cur.rowcount!=1:raise DomainError('已停止接收回复',409)
        previous=text
        last=time.monotonic()
    return update
