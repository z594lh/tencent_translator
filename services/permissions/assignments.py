"""权限分配只改有差异的绑定。角色与个人例外在同一事务校验及保存。"""
from contextlib import contextmanager

from .shop_scope import member_condition, check_delegate, resolve, directory, current as request_scope, pause_revoked, handovers
from .authority import Authority, effective
from core.database import get_db_connection
from core.validation import DomainError


@contextmanager
def transaction():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def validate_ids(values):
    if not isinstance(values, list) or any(type(i) is not int or not 0 < i <= 2147483647 for i in values):
        raise DomainError('请提供有效的编号列表')
    if len(set(values)) != len(values):
        raise DomainError('编号不能重复')
    return set(values)


def roles():
    """角色成员数与授权批量读取，停用角色保留原有授权。"""
    with transaction() as cur:
        return _visible_roles(cur, request_scope())[0]


def _visible_roles(cur, scope):
    rows = [row for row in _list_roles(cur) if all(scope.allows(i) for i in row['shop_ids'])]
    # 按实际人员去重，不把历史残留的无账号绑定算作成员。提交时的角色快照无需查询人数。
    cur.execute(f"""SELECT m.role_id, COUNT(DISTINCT u.id) AS total,
            COUNT(DISTINCT CASE WHEN {member_condition(scope)} THEN u.id END) AS visible
        FROM user_roles m JOIN users u ON u.id=m.user_id GROUP BY m.role_id""")
    counts = {item['role_id']: item for item in cur.fetchall()}
    restricted = set()
    for row in rows:
        count = counts.get(row['id'])
        row['member_count'] = count['visible'] if count else 0
        if count and count['visible'] != count['total']:
            restricted.add(row['id'])
    return rows, restricted


def _list_roles(cur):
    cur.execute("""SELECT id,name,code,description,status,purpose,authority_level,created_at
                 FROM roles ORDER BY authority_level,id""")
    rows = {r['id']: dict(r, permission_ids=[], shop_ids=[]) for r in cur.fetchall()}
    cur.execute('SELECT role_id,permission_id FROM role_permissions ORDER BY role_id,permission_id')
    for item in cur.fetchall():
        if item['role_id'] in rows:
            rows[item['role_id']]['permission_ids'].append(item['permission_id'])
    cur.execute('SELECT role_id,shop_id FROM role_shops ORDER BY role_id,shop_id')
    for item in cur.fetchall():
        if item['role_id'] in rows:
            rows[item['role_id']]['shop_ids'].append(item['shop_id'])
    return [dict(r, permission_count=len(r['permission_ids'])) for r in rows.values()]


def _snapshot(cur, user_id, lock=False):
    cur.execute('SELECT account_type FROM users WHERE id=%s' + (' FOR UPDATE' if lock else ''), (user_id,))
    user = cur.fetchone()
    if not user:
        raise DomainError('人员不存在', 404)
    if user['account_type'] != 'human':
        raise DomainError('系统执行账号不能分配登录角色或个人权限', 409)
    cur.execute('SELECT role_id FROM user_roles WHERE user_id=%s ORDER BY role_id', (user_id,))
    role_ids = [r['role_id'] for r in cur.fetchall()]
    cur.execute('SELECT permission_id,is_grant FROM user_permissions WHERE user_id=%s ORDER BY permission_id', (user_id,))
    personal = cur.fetchall()
    cur.execute('SELECT shop_id,is_grant FROM user_shops WHERE user_id=%s ORDER BY shop_id',(user_id,))
    shops = cur.fetchall()
    return {'role_ids': role_ids,
            'shop_ids':[s['shop_id'] for s in shops if s['is_grant']],
            'deny_shop_ids':[s['shop_id'] for s in shops if not s['is_grant']],
            'grant_ids': [r['permission_id'] for r in personal if r['is_grant']],
            'deny_ids': [r['permission_id'] for r in personal if not r['is_grant']]}


def _require_visible_user(cur, user_id):
    scope = request_scope()
    if not scope.admin:
        cur.execute(f"SELECT u.id FROM users u WHERE u.id=%s AND {member_condition(scope)}", (user_id,))
        if not cur.fetchone():
            raise DomainError('人员不在可管理范围内', 403)


def user_access(user_id):
    with transaction() as cur:
        _require_visible_user(cur, user_id)
        return _snapshot(cur, user_id)


def user_permissions(user_id, *, direct=False):
    # 旧版查询也应使用和人员详情相同的可见范围。
    with transaction() as cur:
        _require_visible_user(cur, user_id)
        if direct:
            cur.execute('SELECT permission_id FROM user_permissions WHERE user_id=%s AND is_grant=1', (user_id,))
            return [r['permission_id'] for r in cur.fetchall()]
        return effective(cur, user_id)


def _check_targets(cur, table, ids):
    if ids:
        cur.execute('SELECT id FROM ' + table + ' WHERE id IN %s ORDER BY id FOR UPDATE', (tuple(sorted(ids)),))
        if len(cur.fetchall()) != len(ids):
            raise DomainError('角色或权限已删除，请刷新后再试', 409)


def _replace_links(cur, table, owner, key, owner_id, before, after):
    # 表和字段名仅由本模块传入固定值。
    removed = before - after
    if removed:
        cur.execute(f'DELETE FROM {table} WHERE {owner}=%s AND {key} IN %s', (owner_id, tuple(removed)))
    if after - before:
        cur.executemany(f'INSERT INTO {table} ({owner},{key}) VALUES (%s,%s)',
                        [(owner_id, item) for item in sorted(after - before)])


SECTION_CODES = {
    'users': 'system:user_manage', 'roles': 'system:role_manage',
    'permissions': 'system:permission_manage', 'menus': 'system:menu_manage',
}


def visible_menus(menus, codes, is_admin):
    """多入口页面使用实际可用的权限码。保留自定义菜单绑定，缺失权限定义时不放行。"""
    visible = []
    for item in menus:
        code = item['permission_code']
        if code=='tasks:page' and not is_admin():
            continue
        if item['permission_id'] is not None and not code:
            continue
        if code and code not in codes:
            if item['path'] == '/system/permissions' and code == SECTION_CODES['users']:
                code = next((c for c in SECTION_CODES.values() if c in codes), None)
                if not code and not is_admin():
                    continue
            elif item['path'] == '/performance' and code == 'performance:view_self' and 'performance:view_all' in codes:
                code = 'performance:view_all'
            else:
                continue
        visible.append(dict(item, permission_code=code))
    parents = {m['id'] for m in visible if not m['parent_id']}
    used = {m['parent_id'] for m in visible if m['parent_id'] in parents}
    return [m for m in visible if m['parent_id'] in parents or
            (not m['parent_id'] and (m['id'] in used or m['path']))]


def workspace(actor):
    with transaction() as cur:
        scope = Authority(cur, actor)
        sections = [key for key, code in SECTION_CODES.items() if scope.admin or code in scope.codes]
        if not sections:
            raise DomainError('没有权限管理权限', 403)
        info = dict(sections=sections, actor_id=actor, admin=scope.admin, level=scope.level,
                    assignable_roles=[], allowed=sorted(scope.allowed), protected_roles=[])
        # 分配所需的只读目录与授权范围来自同一快照，无需开放全局定义编辑权。
        if 'users' in sections or 'roles' in sections:
            cur.execute('SELECT id,code,name,module,type,description FROM permissions ORDER BY module,type,id')
            catalog = cur.fetchall()
            allowed = resolve(cur,actor)
            rows, restricted = _visible_roles(cur, allowed)
            info.update(catalog=catalog, roles=rows, shops=directory(cur,allowed),
                        handovers=handovers(cur,allowed))
            visible = {r['id'] for r in info['roles']}
            info['assignable_roles'] = sorted(scope.assignable_roles(cur) & visible)
            info['protected_roles'] = sorted((scope.protected_roles(cur) & visible) | restricted)
            # 只有角色管理权时保留组的交接总数，不透出具体人员归属。
            if 'users' not in sections:
                totals = {}
                for row in info['handovers']:
                    if not row['sole_role'] or row['sole_role'] not in visible:
                        continue
                    key = (row['sole_role'], row['shop_id'])
                    item = totals.setdefault(key, dict(sole_role=key[0], shop_id=key[1], skus=0, managed=0))
                    for field in ('skus', 'managed'):
                        item[field] += row[field]
                info['handovers'] = list(totals.values())
        return info


def change_status(actor, user_id, status):
    with transaction() as cur:
        scope = Authority(cur, actor, write=True)
        scope.require('system:user_manage')
        cur.execute('SELECT account_type FROM users WHERE id=%s FOR UPDATE', (user_id,))
        row = cur.fetchone()
        if not row:
            raise DomainError('人员不存在', 404)
        if row['account_type'] != 'human':
            scope.require()
        cur.execute('SELECT role_id FROM user_roles WHERE user_id=%s', (user_id,))
        role_ids = [r['role_id'] for r in cur.fetchall()]
        check_delegate(cur,scope,[user_id])
        scope.check_member(user_id, role_ids)
        if status:
            scope.check_scope({p['id'] for p in effective(cur, user_id)})
        if status:
            cur.execute('UPDATE users SET status=1 WHERE id=%s', (user_id,))
        else:
            # 停用即注销，重新启用时不能恢复之前签发的会话。
            cur.execute('UPDATE users SET status=0,login_token=NULL,token_expire=NULL WHERE id=%s', (user_id,))
            pause_revoked(cur,user=user_id)


def save_role(actor, role_id, permission_ids, expected=None, *, shops=False):
    selected = validate_ids(permission_ids)
    with transaction() as cur:
        scope = Authority(cur, actor, write=True)
        scope.require('system:role_manage')
        if role_id in scope.protected_roles(cur):
            raise DomainError('只能修改下级角色，且成员中不能包含同级或上级人员', 403)
        if role_id not in scope.roles:
            raise DomainError('角色不存在', 404)
        if shops != (scope.roles[role_id]['purpose']=='shop'):
            raise DomainError('角色类型与授权内容不符')
        cur.execute('SELECT user_id FROM user_roles WHERE role_id=%s',(role_id,))
        members = [r['user_id'] for r in cur.fetchall()]
        check_delegate(cur,scope,members,[role_id])
        if shops:
            resolve_scope = resolve(cur, actor)
            for sid in selected:
                resolve_scope.require(sid)
            cur.execute('SELECT shop_id FROM role_shops WHERE role_id=%s',(role_id,))
            before = {r['shop_id'] for r in cur.fetchall()}
            if validate_ids(expected) != before:
                raise DomainError('店铺授权已变化，请刷新',409)
            _check_targets(cur,'amazon_shops',selected)
            if selected - before and not scope.admin:
                for member in members:
                    scope.check_scope({p['id'] for p in effective(cur,member)})
            _replace_links(cur,'role_shops','role_id','shop_id',role_id,before,selected)
            if before - selected:
                pause_revoked(cur,role=role_id)
            return
        cur.execute('SELECT permission_id FROM role_permissions WHERE role_id=%s', (role_id,))
        current = {r['permission_id'] for r in cur.fetchall()}
        if expected is not None and validate_ids(expected) != current:
            raise DomainError('角色权限已被其他人修改，请刷新后核对', 409)
        scope.check_scope(selected ^ current)
        _check_targets(cur, 'permissions', selected)
        _replace_links(cur, 'role_permissions', 'role_id', 'permission_id', role_id, current, selected)


def save_user(actor, user_id, changes, expected=None, role_snapshot=None):
    """兼容旧版只传显式允许或角色列表，未传部分不清空。"""
    keys = {'shop_ids','deny_shop_ids','role_ids', 'grant_ids', 'deny_ids'}
    if not isinstance(changes, dict) or not changes or not changes.keys() <= keys:
        raise DomainError('授权内容无效')
    requested = {k: validate_ids(v) for k, v in changes.items()}
    with transaction() as cur:
        scope = Authority(cur, actor, write=True)
        scope.require('system:user_manage')
        state = _snapshot(cur, user_id, lock=True)
        if expected is not None and expected != state:
            raise DomainError('人员授权已发生变化，请刷新后核对再保存', 409)
        before = {k: set(v) for k, v in state.items()}
        after = {**before, **requested}
        if after['grant_ids'] & after['deny_ids']:
            raise DomainError('同一权限不能同时允许和拒绝，请刷新后核对', 409)
        scope.check_member(user_id, before['role_ids'] | after['role_ids'])
        check_delegate(cur,scope,[user_id],before['role_ids'] | after['role_ids'])
        if after['shop_ids'] & after['deny_shop_ids']:
            raise DomainError('店铺授权冲突')
        changed_shops = (before['shop_ids'] ^ after['shop_ids']) | (before['deny_shop_ids'] ^ after['deny_shop_ids'])
        if changed_shops:
            own = resolve(cur,actor)
            for sid in changed_shops:
                own.require(sid)
            _check_targets(cur,'amazon_shops',changed_shops)
            cur.execute('DELETE FROM user_shops WHERE user_id=%s AND shop_id IN %s',(user_id,tuple(changed_shops)))
            rows = [(user_id,sid,int(sid in after['shop_ids'])) for sid in changed_shops
                    if sid in after['shop_ids'] or sid in after['deny_shop_ids']]
            if rows:
                cur.executemany('INSERT INTO user_shops(user_id,shop_id,is_grant) VALUES (%s,%s,%s)',rows)
        if role_snapshot is not None:
            involved = before['role_ids'] | after['role_ids']
            current = [{k: role[k] for k in ('id', 'authority_level', 'status', 'permission_ids','shop_ids')}
                       for role in _list_roles(cur) if role['id'] in involved]
            if current != role_snapshot:
                raise DomainError('关联角色的权限或等级已变化，请刷新后重新确认', 409)
        added = after['role_ids'] - before['role_ids']
        if any(not scope.roles.get(r, {}).get('status') for r in added):
            raise DomainError('不能分配停用或已删除的角色', 409)
        changed_roles = before['role_ids'] ^ after['role_ids']
        if changed_roles and not scope.admin:
            cur.execute('SELECT DISTINCT permission_id FROM role_permissions WHERE role_id IN %s', (tuple(changed_roles),))
            scope.check_scope({r['permission_id'] for r in cur.fetchall()})
        if 'role_ids' in requested:
            _check_targets(cur, 'roles', after['role_ids'])
            _replace_links(cur, 'user_roles', 'user_id', 'role_id', user_id,
                           before['role_ids'], after['role_ids'])
        changed = (before['grant_ids'] ^ after['grant_ids']) | (before['deny_ids'] ^ after['deny_ids'])
        scope.check_scope(changed)
        if changed:
            _check_targets(cur, 'permissions', changed)
            cur.execute('DELETE FROM user_permissions WHERE user_id=%s AND permission_id IN %s',
                        (user_id, tuple(changed)))
            rows = [(user_id, pid, int(pid in after['grant_ids'])) for pid in sorted(changed)
                    if pid in after['grant_ids'] or pid in after['deny_ids']]
            if rows:
                cur.executemany('INSERT INTO user_permissions (user_id,permission_id,is_grant) VALUES (%s,%s,%s)', rows)
        if changed_roles or changed_shops:
            if not scope.admin:
                scope.check_scope({p['id'] for p in effective(cur,user_id)})
            pause_revoked(cur,user=user_id)
        return {k: sorted(v) for k, v in after.items()}
