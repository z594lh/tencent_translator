"""托管和个人方案共享时区口径及同商品互斥锁。"""
from services.ai import database
from services.business_reports.calendar import US_ZONE
from datetime import datetime, timedelta, timezone
from contextlib import contextmanager
from services.ai.core.codec import digest
from services.listing_performance.common import DomainError

BJ=timezone(timedelta(hours=8))
SOURCE_ZONE=US_ZONE


class LockBusy(DomainError):
    """同一商品正在处理，只标记尚未取得互斥锁的情况。"""


def clock():
    """返回带UTC时区的任务时钟，便于计划任务与隔离验证共用。"""
    return datetime.now(timezone.utc)


@contextmanager
def lock(managed):
    """获取同ASIN互斥锁并在退出时释放，避免并发重复运行。"""
    conn=database.get_db_connection();name='ai_managed:'+digest([managed['shop_id'],managed['asin']])[:40];got=False
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT GET_LOCK(%s,0) acquired',(name,));got=cur.fetchone()['acquired']==1
        conn.rollback()
        if not got:raise LockBusy('该ASIN每日流程正在运行，请刷新优化历史，不重复启动',409)
        yield
    finally:
        try:
            if got:
                with conn.cursor() as cur:cur.execute('SELECT RELEASE_LOCK(%s)',(name,))
        finally:conn.close()
