"""业务上报边界。仅传固定标题与内部原因码。独立短事务，失败只记安全日志。"""
from functools import wraps
import logging
from time import monotonic

from core.database import get_db_connection, transaction
from core.exceptions import context, digest, LEVELS
from . import repository

log = logging.getLogger(__name__)
_retry_after = 0


def isolated(fn):
    @wraps(fn)
    def safe(*args, **kwargs):
        global _retry_after
        try:
            if monotonic() < _retry_after:
                log.warning('异常中心暂不可用，保留原业务日志 [%s]', fn.__name__)
                return
            return fn(*args, **kwargs)
        except Exception as exc:
            _retry_after = monotonic() + 10
            log.warning('异常中心上报失败 [%s] %s', fn.__name__, type(exc).__name__)
    return safe


def _connect():
    return get_db_connection(timeout=2)


@isolated
def check(module, batch, findings, *, shop_id=0, market='', scope=''):
    """仅完整检查成功才传入批次。空结果仅恢复同一店铺、账户、批次曾报过的对象。"""
    shop_id = int(shop_id or 0)
    market = market or ''
    group = digest(module, shop_id, market, scope, batch) if batch is not None else None
    events = []
    for item in findings:
        level = item.get('level', 'warning')
        if level not in LEVELS:
            raise ValueError('异常等级无效')
        code = item['code']
        detail = context(item, item.get('error'))
        fingerprint = digest(module, shop_id, market, scope, code, item.get('feature', ''))
        entity = digest(group, item.get('ref') or detail.get('run_id') or detail.get('job_id') or code)
        events.append((fingerprint, entity, code, item['title'], level, detail))
    with transaction(write=True, read_committed=True, connect=_connect) as cur:
        cur.execute('SET SESSION innodb_lock_wait_timeout=1')
        repository.record(cur, module, shop_id, market, group, events)


def report(module, code, title, *, shop_id=0, market='', scope='', **fields):
    check(module, None, [dict(code=code, title=title, **fields)], shop_id=shop_id, market=market, scope=scope)
