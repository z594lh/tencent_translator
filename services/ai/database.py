"""AI 保持每个事务 READ COMMITTED，默认只读。"""
from core.database import get_db_connection, transaction as _transaction


def transaction(write=False):
    return _transaction(write=write, read_committed=True, connect=get_db_connection)
