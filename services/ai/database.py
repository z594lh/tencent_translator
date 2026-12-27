"""AI 各场景共用的短事务入口，外部请求在事务外发生。"""
from contextlib import contextmanager
from services.mysql_service import get_db_connection


@contextmanager
def transaction(write=False):
    """统一短事务、失败回滚和连接释放，不把HTTP等待放入数据库事务。"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute('SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED')
            if not write:cur.execute('SET TRANSACTION READ ONLY')
            conn.begin()
            yield cur
        conn.commit() if write else conn.rollback()
    except Exception:
        conn.rollback();raise
    finally:
        conn.close()
