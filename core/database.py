"""统一连接配置。特殊事务隔离级别由调用方显式选择。"""
import os
from contextlib import contextmanager
import pymysql
from dotenv import load_dotenv

# 连接池外的每次取连接也不能刷新进程内其他服务的凭证。
load_dotenv(override=False)


def get_db_connection(*, timeout=None):
    """获取 MySQL 数据库连接"""
    return pymysql.connect(
        host=os.getenv("DB_HOST", "localhost"),
        user=os.getenv("DB_USER", "remote_user"),
        password=os.getenv("DB_PASSWORD", ""),
        database=os.getenv("DB_NAME", "ai_image_project"),
        charset='utf8mb4',
        cursorclass=pymysql.cursors.DictCursor,
        **({'connect_timeout': timeout, 'read_timeout': timeout, 'write_timeout': timeout} if timeout else {})
    )


@contextmanager
def transaction(*, write=False, read_committed=False, connect=get_db_connection):
    """只管理本次新建的连接。外部持有的事务应传递游标，避免嵌套提交。"""
    conn = connect()
    try:
        with conn.cursor() as cursor:
            if read_committed:
                cursor.execute('SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED')
            if not write:
                cursor.execute('SET TRANSACTION READ ONLY')
            conn.begin()
            yield cursor
        if write:
            conn.commit()
        else:
            conn.rollback()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
