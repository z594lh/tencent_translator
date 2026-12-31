"""店铺授权只确定数据边界。功能权限及 SKU 负责人仍由原业务判断。"""
from dataclasses import dataclass
from flask import has_request_context, g
from core.validation import DomainError


@dataclass(frozen=True)
class Scope:
    admin: bool
    ids: frozenset
    actor: int = 0

    def allows(self, shop):
        value = str(shop)
        return self.admin or (len(value) <= 10 and value.isascii() and value.isdigit() and int(value) in self.ids)

    def require(self, shop):
        if not self.allows(shop):
            raise DomainError('没有该店铺的数据权限', 403)

    def condition(self, column):
        # 只接受代码指定列名，编号来自数据库整数主键。
        if self.admin:
            return '1=1'
        ids = ','.join(str(int(i)) for i in sorted(self.ids))
        return f'{column} IN ({ids})' if ids else '0=1'


def resolve(cur, actor):
    cur.execute("""SELECT r.code,r.purpose,rs.shop_id FROM users u
        LEFT JOIN user_roles ur ON ur.user_id=u.id
        LEFT JOIN roles r ON r.id=ur.role_id AND r.status=1
        LEFT JOIN role_shops rs ON rs.role_id=r.id AND r.purpose='shop'
        WHERE u.id=%s AND u.status=1 AND u.account_type='human'""", (actor,))
    rows = cur.fetchall()
    if not rows:
        return Scope(False, frozenset())
    if any(r['purpose']=='function' and r['code']=='admin' for r in rows):
        return Scope(True, frozenset(), actor)
    ids = {r['shop_id'] for r in rows if r['shop_id']}
    cur.execute('SELECT shop_id,is_grant FROM user_shops WHERE user_id=%s', (actor,))
    for row in cur.fetchall():
        (ids.add if row['is_grant']==1 else ids.discard)(row['shop_id'])
    return Scope(False, frozenset(ids), actor)


def current():
    # 定时巡检使用系统身份。个人任务、托管及回调须另按执行人复核。
    if not has_request_context():
        return Scope(True, frozenset())
    return getattr(g,'shop_scope',Scope(False, frozenset()))


def directory(cur, scope):
    cur.execute('SELECT id,shop_name,marketplace_id,status FROM amazon_shops WHERE '+scope.condition('id')+' ORDER BY id')
    return list(cur.fetchall())


def member_condition(scope):
    """权限管理的人员查询统一使用 users u。跨范围人员的完整绑定不能对局部管理员展开。"""
    if scope.admin:
        return '1=1'
    return f"""NOT EXISTS (SELECT 1 FROM user_shops us WHERE us.user_id=u.id
                    AND NOT ({scope.condition('us.shop_id')}))
            AND NOT EXISTS (SELECT 1 FROM user_roles ur JOIN role_shops rs ON rs.role_id=ur.role_id
                    WHERE ur.user_id=u.id AND NOT ({scope.condition('rs.shop_id')}))
            AND NOT EXISTS (SELECT 1 FROM user_roles ur JOIN roles ar ON ar.id=ur.role_id
                    WHERE ur.user_id=u.id AND ar.purpose='function' AND ar.code='admin')"""


def require_visible_role(cur, scope, role_id):
    # 校验角色本身的完整范围，不能通过共有成员查看未授权的店铺组。
    cur.execute(f"""SELECT r.id FROM roles r WHERE r.id=%s AND NOT EXISTS
        (SELECT 1 FROM role_shops rs WHERE rs.role_id=r.id AND NOT ({scope.condition('rs.shop_id')}))""",
                (role_id,))
    if not cur.fetchone():
        raise DomainError('角色不存在或不在可见范围内', 404)


def check_delegate(cur, scope, users=(), roles=()):
    """检查完整潜在范围，不能借停用、移除拒绝或编辑共享角色跨店委派。"""
    if scope.admin:
        return
    own = resolve(cur, scope.actor)
    if roles:
        cur.execute('SELECT shop_id FROM role_shops WHERE role_id IN %s', (tuple(roles),))
        for row in cur.fetchall():
            own.require(row['shop_id'])
    if users:
        cur.execute("""SELECT shop_id FROM user_shops WHERE user_id IN %s
            UNION SELECT rs.shop_id FROM user_roles ur JOIN role_shops rs ON rs.role_id=ur.role_id
            WHERE ur.user_id IN %s""", (tuple(users),tuple(users)))
        for row in cur.fetchall():
            own.require(row['shop_id'])


def for_actor(actor):
    """任务、工具、审批执行均重新查实际人的最新范围。"""
    from core.database import transaction
    with transaction() as cur:
        return resolve(cur,actor)


def candidate_shops(cur):
    """批量读取有效人员与可分配站点，保留历史归属供绩效核算。"""
    cur.execute("""SELECT u.id user_id,s.id shop_id FROM users u CROSS JOIN amazon_shops s
        LEFT JOIN user_shops us ON us.user_id=u.id AND us.shop_id=s.id
        WHERE u.status=1 AND u.account_type='human' AND s.status=1 AND """+current().condition('s.id')+"""
        AND (EXISTS (SELECT 1 FROM user_roles ur JOIN roles r ON r.id=ur.role_id
                     WHERE ur.user_id=u.id AND r.status=1 AND r.purpose='function' AND r.code='admin')
          OR COALESCE(us.is_grant,EXISTS (SELECT 1 FROM user_roles ur JOIN roles r ON r.id=ur.role_id
                     JOIN role_shops rs ON rs.role_id=r.id
                     WHERE rs.shop_id=s.id AND ur.user_id=u.id AND r.status=1 AND r.purpose='shop'))=1)
        ORDER BY u.id,s.id""")
    result = {}
    for row in cur.fetchall():
        result.setdefault(row['user_id'], []).append(row['shop_id'])
    return result


def require_file(cur, module, task_id, scope):
    tables = {'amazon_invoice_export':'fba_invoice_tasks', 'fba_tools':'fba_label_tasks'}
    cur.execute('SELECT shop_id FROM '+tables[module]+' WHERE id=%s',(task_id,))
    row = cur.fetchone()
    if not row:
        raise DomainError('文件任务不可用',404)
    scope.require(row['shop_id'])


def handovers(cur, scope):
    """只给权限管理页返回当前与预约归属计数。历史绩效不跟随权限改写。"""
    cur.execute(f"""
        SELECT h.owner_user_id user_id,s.shop_id,COUNT(DISTINCT s.id) skus,0 managed
          FROM listing_responsibility_history h
          JOIN listing_responsibility_scopes s ON s.id=h.scope_id
          JOIN users u ON u.id=h.owner_user_id AND u.account_type='human'
         WHERE h.voided_at IS NULL AND (h.effective_to_utc IS NULL OR h.effective_to_utc>UTC_TIMESTAMP(3))
           AND {scope.condition('s.shop_id')} AND {member_condition(scope)}
         GROUP BY h.owner_user_id,s.shop_id
         UNION ALL
        SELECT a.actor_id,a.shop_id,0,COUNT(*) FROM ai_operation_managed_asins a
          JOIN users u ON u.id=a.actor_id
         WHERE a.enabled=1 AND {scope.condition('a.shop_id')} AND {member_condition(scope)}
         GROUP BY a.actor_id,a.shop_id""")
    counts = list(cur.fetchall())
    cur.execute(f"""SELECT ur.user_id,rs.shop_id,ur.role_id FROM role_shops rs
          JOIN user_roles ur ON ur.role_id=rs.role_id JOIN roles r ON r.id=ur.role_id
          WHERE r.status=1 AND r.purpose='shop' AND {scope.condition('rs.shop_id')}
          AND NOT EXISTS (SELECT 1 FROM user_shops us WHERE us.shop_id=rs.shop_id AND us.user_id=ur.user_id)
          AND NOT EXISTS (SELECT 1 FROM user_roles a JOIN roles ar ON ar.id=a.role_id
                           WHERE a.user_id=ur.user_id AND ar.code='admin' AND ar.status=1)""")
    sources = {}
    for row in cur.fetchall():
        sources.setdefault((row['user_id'],row['shop_id']),[]).append(row['role_id'])
    for item in counts:
        roles = sources.get((item['user_id'],item['shop_id']),[])
        item['sole_role'] = roles[0] if len(roles)==1 else None
    return counts


def pause_revoked(cur, *, user=None, role=None):
    """与撤权同一事务暂停，不自动恢复或改写 AI 归属和历史。"""
    if user is None and role is None:
        raise ValueError('须指定受影响的账号或角色')
    clause = 'actor_id=%s' if user is not None else 'actor_id IN (SELECT user_id FROM user_roles WHERE role_id=%s)'
    cur.execute('SELECT id,actor_id,shop_id FROM ai_operation_managed_asins WHERE enabled=1 AND '
                + clause + ' ORDER BY id FOR UPDATE', (user if user is not None else role,))
    rows = cur.fetchall()
    scopes = {actor: resolve(cur,actor) for actor in {r['actor_id'] for r in rows}}
    stop = [r['id'] for r in rows if not scopes[r['actor_id']].allows(r['shop_id'])]
    if stop:
        cur.execute('UPDATE ai_operation_managed_asins SET enabled=0,updated_at=UTC_TIMESTAMP(3) WHERE id IN %s',
                    (tuple(stop),))
