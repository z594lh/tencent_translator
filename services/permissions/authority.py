"""委派边界按操作者的实时有效权限计算，不能信任浏览器回传的角色或等级。"""
from core.validation import DomainError


def effective(cur, user_id):
    cur.execute("""SELECT DISTINCT p.id,p.code,p.name,p.type,p.module
        FROM permissions p JOIN role_permissions rp ON rp.permission_id=p.id
        JOIN user_roles ur ON ur.role_id=rp.role_id JOIN roles r ON r.id=ur.role_id
        WHERE ur.user_id=%s AND r.status=1 AND r.purpose='function'""", (user_id,))
    rows = {r['id']: r for r in cur.fetchall()}
    cur.execute("""SELECT p.id,p.code,p.name,p.type,p.module,up.is_grant
        FROM permissions p JOIN user_permissions up ON up.permission_id=p.id WHERE up.user_id=%s""", (user_id,))
    for row in cur.fetchall():
        if row['is_grant']:
            rows[row['id']] = row
        else:
            rows.pop(row['id'], None)
    return list(rows.values())


def active_codes(cur, actor, *, lock=False):
    """外部验证结束后按实际接口权限复核；写入与权限变更按相同顺序串行。"""
    if lock:
        cur.execute('SELECT id FROM roles ORDER BY id FOR UPDATE')
        cur.fetchall()
    cur.execute("SELECT id FROM users WHERE id=%s AND status=1 AND account_type='human'", (actor,))
    if not cur.fetchone():
        return set()
    return {row['code'] for row in effective(cur, actor)}


class Authority:
    def __init__(self, cur, actor, write=False):
        # 管理写入先按相同顺序锁住小型角色表，再读取操作者快照，避免并发撤权后沿用旧范围。
        cur.execute('SELECT id,code,status,purpose,authority_level FROM roles ORDER BY id' + (' FOR UPDATE' if write else ''))
        self.roles = {r['id']: r for r in cur.fetchall()}
        cur.execute("SELECT id FROM users WHERE id=%s AND account_type='human' AND status=1", (actor,))
        if not cur.fetchone():
            raise DomainError('当前账号不可用', 403)
        self.actor = actor
        cur.execute('SELECT role_id FROM user_roles WHERE user_id=%s', (actor,))
        active = [self.roles[r['role_id']] for r in cur.fetchall() if self.roles.get(r['role_id'], {}).get('status') and self.roles[r['role_id']]['purpose']=='function']
        self.admin = any(r['code'] == 'admin' for r in active)
        self.level = min((r['authority_level'] for r in active), default=None)
        perms = effective(cur, actor)
        self.codes = {p['code'] for p in perms}
        self.allowed = {p['id'] for p in perms}

    def require(self, code=None):
        if not self.admin and (not self.level or not code or code not in self.codes):
            raise DomainError('没有对应管理权限或未分配有效角色', 403)

    def check_scope(self, ids):
        if not self.admin and not ids <= self.allowed:
            raise DomainError('不能变更自己未拥有的权限，请联系管理员', 403)

    def assignable_roles(self, cur):
        """无角色账号不算下级，只有能分配有效下级角色的人可以接收新人。"""
        active = {r['id'] for r in self.roles.values() if r['status']}
        if self.admin:
            return active
        if not self.level:
            return set()
        candidates = {rid for rid in active if self.roles[rid]['purpose']=='shop' or self.roles[rid]['authority_level'] > self.level}
        if candidates:
            cur.execute('SELECT role_id,permission_id FROM role_permissions WHERE role_id IN %s',
                        (tuple(candidates),))
            candidates.difference_update(r['role_id'] for r in cur.fetchall() if r['permission_id'] not in self.allowed)
            from .shop_scope import resolve
            shops = resolve(cur,self.actor)
            cur.execute('SELECT role_id FROM role_shops WHERE NOT (' + shops.condition('shop_id') + ')')
            candidates.difference_update(r['role_id'] for r in cur.fetchall())
        return candidates

    def check_member(self, user_id, role_ids):
        if user_id == self.actor:
            raise DomainError('不能修改自己的授权或账号状态', 403)
        role_ids = [r for r in role_ids if self.roles.get(r, {}).get('purpose') != 'shop']
        if not self.admin and not role_ids:
            raise DomainError('请先为新人员分配可管理的下级角色', 403)
        if not self.admin and any(r not in self.roles or self.roles[r]['authority_level'] <= self.level for r in role_ids):
            raise DomainError('只能管理下级人员及分配下级角色', 403)

    def protected_roles(self, cur):
        if self.admin:
            return set()
        if not self.level:
            return set(self.roles)
        # 共享角色影响所有绑定人员。目标成员的停用角色也参与保护，防止停用期间降低保护范围。
        cur.execute("""SELECT DISTINCT u.role_id FROM user_roles u
            JOIN user_roles peers ON peers.user_id=u.user_id JOIN roles r ON r.id=peers.role_id
            WHERE r.purpose='function' AND r.authority_level<=%s""", (self.level,))
        return {r['role_id'] for r in cur.fetchall()} | {
            r['id'] for r in self.roles.values() if r['purpose']=='function' and r['authority_level'] <= self.level}
