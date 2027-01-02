"""更新公告生命周期，公示与确认按公告编号，不按前端构建号。"""
from datetime import datetime
from zoneinfo import ZoneInfo
from pymysql.err import IntegrityError

from core.database import transaction
from core.time import day_bounds
from core.validation import DomainError, positive_id
from services.permissions.authority import active_codes
from . import repository as repo

MANAGE = 'system:announcements:manage'
PAGE = 10


def latest(actor):
    with transaction() as cur:
        return repo.latest(cur, actor)


def _offset(page):
    number = positive_id(page, '页码')
    if number > 100000:
        raise DomainError('页码超出范围')
    return (number - 1) * PAGE


def page(actor, number, *, admin=False):
    with transaction() as cur:
        return repo.page(cur, actor, admin, _offset(number), PAGE)


def detail(actor, aid, *, admin=False):
    with transaction() as cur:
        return repo.detail(cur, actor, aid, admin)


def _revision(data):
    if not isinstance(data, dict):
        raise DomainError('请求格式无效')
    return positive_id(data.get('revision'), '公告修订号')


def respond(actor, aid, data):
    revision = _revision(data)
    with transaction(write=True) as cur:
        repo.locked(cur, aid, revision, published_only=True)
        if data.get('action') == 'read':
            repo.acknowledge(cur, actor, aid)
        elif data.get('action') == 'later':
            today = datetime.now(ZoneInfo('Asia/Shanghai')).date()
            repo.defer(cur, actor, aid, day_bounds(today, 'Asia/Shanghai')[1])
        else:
            raise DomainError('无效的阅读操作')
        return repo.receipt(cur, actor, aid)


def _fields(data):
    if not isinstance(data, dict):
        raise DomainError('请求格式无效')
    values = []
    for key, label, limit in [('version','版本号',40), ('title','标题',100),
                              ('summary','摘要',2000), ('content','完整内容',50000)]:
        value = data.get(key)
        if not isinstance(value, str) or not value.strip() or len(value.strip()) > limit:
            raise DomainError(f'{label}须填写且不超过 {limit} 字')
        values.append(value.strip())
    return values


def manage(actor, aid, data, action):
    fields = _fields(data) if action == 'save' else None
    revision = _revision(data) if aid is not None else None
    try:
        with transaction(write=True) as cur:
            if MANAGE not in active_codes(cur, actor, lock=True):
                raise DomainError('没有公告管理权限', 403)
            if aid is None:
                aid = repo.insert(cur, actor, fields)
            else:
                row = repo.locked(cur, aid, revision)
                if action == 'save':
                    if row['state'] != 'draft' and fields[0] != row['version']:
                        raise DomainError('发布后不能更改版本号，请为新版本新建公告')
                    repo.edit(cur, actor, aid, fields)
                elif action == 'publish' and row['state'] in ('draft', 'withdrawn'):
                    repo.change_state(cur, actor, aid, 'published')
                elif action == 'withdraw' and row['state'] == 'published':
                    repo.change_state(cur, actor, aid, 'withdrawn')
                else:
                    raise DomainError('当前公告状态不允许此操作', 409)
            return repo.detail(cur, actor, aid, True)
    except IntegrityError as exc:
        if exc.args[0] == 1062:
            raise DomainError('该版本号已使用，请检查已有公告', 409) from None
        raise


def readership(aid, number, mode):
    if mode not in ('all', 'read', 'unread'):
        raise DomainError('阅读筛选项无效')
    with transaction() as cur:
        return repo.readership(cur, aid, _offset(number), PAGE, mode)
