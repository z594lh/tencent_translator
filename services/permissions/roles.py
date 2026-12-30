"""角色定义只允许管理员维护。成员授权和权限绑定由 assignments 管理。"""
from core.validation import DomainError
from .assignments import transaction
from .authority import Authority
from .shop_scope import pause_revoked


def save(actor, body, role_id=None):
    fields = {'purpose', 'name', 'code', 'description', 'authority_level', 'status'}
    if not isinstance(body, dict) or not body or not body.keys() <= fields:
        raise DomainError('角色信息无效')
    values = dict(body)
    for key, limit in [('name', 50), ('code', 50), ('description', 255)]:
        if key not in values:
            continue
        if not isinstance(values[key], str) or len(values[key].strip()) > limit:
            raise DomainError(f'角色信息格式无效或超过 {limit} 字')
        values[key] = values[key].strip()
        if key != 'description' and not values[key]:
            raise DomainError('角色名称和标识不能为空')
    status = values.get('status', 1)
    if type(status) is not int or status not in (0, 1):
        raise DomainError('角色状态无效')
    with transaction() as cur:
        scope = Authority(cur, actor, write=True)
        scope.require()
        current = scope.roles.get(role_id)
        if role_id is not None and not current:
            raise DomainError('角色不存在', 404)
        level = values.get('authority_level', current['authority_level'] if current else 3)
        purpose = values.get('purpose', current['purpose'] if current else 'function')
        if purpose not in ('shop','function') or (current and current['purpose'] != purpose):
            raise DomainError('角色类型无效或不能更改')
        if purpose == 'shop':
            values['authority_level'] = level = 3
        if current and current['code'] == 'admin':
            if type(level) is not int or level != 1 or not status:
                raise DomainError('管理员必须启用并保持 1 级', 403)
        elif type(level) is not int or not 2 <= level <= 99:
            raise DomainError('角色等级须为 2 至 99')
        if not current:
            if not values.get('name') or not values.get('code') or values['code'].lower() == 'admin':
                raise DomainError('请填写角色名称和标识，admin 为保留标识')
            cur.execute('SELECT id FROM roles WHERE code=%s', (values['code'],))
            if cur.fetchone():
                raise DomainError('角色标识已存在', 409)
            cur.execute('INSERT INTO roles (name,code,description,status,authority_level,purpose) VALUES (%s,%s,%s,%s,%s,%s)',
                        (values['name'], values['code'], values.get('description', ''), status, level, purpose))
            return dict(values, id=cur.lastrowid)
        if values.pop('code', current['code']) != current['code']:
            raise DomainError('角色标识不可修改')
        if values:
            columns = ','.join(f'{key}=%s' for key in values)
            cur.execute('UPDATE roles SET ' + columns + ' WHERE id=%s', (*values.values(), role_id))
        if purpose == 'shop' and not status:
            pause_revoked(cur,role=role_id)
        return dict(values, id=role_id)


def remove(actor, role_id):
    with transaction() as cur:
        scope = Authority(cur, actor, write=True)
        scope.require()
        if role_id not in scope.roles:
            raise DomainError('角色不存在', 404)
        if scope.roles[role_id]['code'] == 'admin':
            raise DomainError('管理员角色不可删除', 403)
        cur.execute('DELETE FROM role_shops WHERE role_id=%s', (role_id,))
        if scope.roles[role_id]['purpose']=='shop':
            pause_revoked(cur,role=role_id)
        cur.execute('DELETE FROM role_permissions WHERE role_id=%s', (role_id,))
        cur.execute('DELETE FROM user_roles WHERE role_id=%s', (role_id,))
        cur.execute('DELETE FROM roles WHERE id=%s', (role_id,))
