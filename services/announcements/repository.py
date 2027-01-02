"""网站更新公告。时间存 UTC，人员统计按当前启用的人类账号。"""
from core.validation import DomainError

FIELDS = 'a.id,a.version,a.title,a.revision,a.published_at'
READ_JOIN = 'LEFT JOIN system_announcement_reads r ON r.announcement_id=a.id AND r.user_id=%s'
AUDIENCE = "u.status=1 AND u.account_type='human'"


def latest(cur, actor):
    # 只考虑最新发布的一篇，不会在读完后逐篇弹出旧公告。
    cur.execute(f"""SELECT {FIELDS},r.read_at,
            IF(r.read_at IS NULL AND (r.remind_at IS NULL OR r.remind_at<=UTC_TIMESTAMP(3)),a.summary,NULL) summary
        FROM system_announcements a {READ_JOIN}
        WHERE a.state='published' ORDER BY a.published_at DESC,a.id DESC LIMIT 1""", (actor,))
    return cur.fetchone()


def page(cur, actor, admin, offset, limit):
    where = '' if admin else "WHERE a.state='published'"
    cur.execute('SELECT COUNT(*) n FROM system_announcements a ' + where)
    total = cur.fetchone()['n']
    if admin:
        cur.execute(f"""SELECT {FIELDS},a.state,a.updated_at FROM system_announcements a
            ORDER BY a.updated_at DESC,a.id DESC LIMIT %s OFFSET %s""", (limit, offset))
    else:
        cur.execute(f"""SELECT {FIELDS},r.read_at FROM system_announcements a {READ_JOIN}
            {where} ORDER BY a.published_at DESC,a.id DESC LIMIT %s OFFSET %s""", (actor, limit, offset))
    return dict(total=total, items=cur.fetchall())


def detail(cur, actor, aid, admin=False):
    if admin:
        cur.execute(f"""SELECT {FIELDS},a.state,a.updated_at,a.summary,a.content
            FROM system_announcements a WHERE a.id=%s""", (aid,))
    else:
        cur.execute(f"""SELECT {FIELDS},a.summary,a.content,r.read_at FROM system_announcements a {READ_JOIN}
            WHERE a.id=%s AND a.state='published'""", (actor, aid))
    row = cur.fetchone()
    if not row:
        raise DomainError('公告不存在或已撤回', 404)
    return row


def locked(cur, aid, revision, published_only=False):
    cur.execute("""SELECT state,version,revision FROM system_announcements WHERE id=%s """ +
                ('LOCK IN SHARE MODE' if published_only else 'FOR UPDATE'), (aid,))
    row = cur.fetchone()
    if not row or (published_only and row['state'] != 'published'):
        raise DomainError('公告不存在或已撤回', 404)
    if row['revision'] != revision:
        raise DomainError('公告有更新，请重新打开后操作', 409)
    return row


def acknowledge(cur, actor, aid):
    cur.execute("""INSERT INTO system_announcement_reads(announcement_id,user_id,read_at)
        VALUES (%s,%s,UTC_TIMESTAMP(3))
        ON DUPLICATE KEY UPDATE read_at=COALESCE(read_at,VALUES(read_at)),remind_at=NULL""", (aid, actor))


def defer(cur, actor, aid, until):
    cur.execute("""INSERT INTO system_announcement_reads(announcement_id,user_id,remind_at)
        VALUES (%s,%s,%s)
        ON DUPLICATE KEY UPDATE remind_at=IF(read_at IS NULL,VALUES(remind_at),NULL)""", (aid, actor, until))


def receipt(cur, actor, aid):
    cur.execute('SELECT read_at,remind_at FROM system_announcement_reads WHERE announcement_id=%s AND user_id=%s',
                (aid, actor))
    return cur.fetchone()


def insert(cur, actor, fields):
    cur.execute("""INSERT INTO system_announcements(version,title,summary,content,created_by,updated_by,created_at,updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))""", (*fields, actor, actor))
    return cur.lastrowid


def edit(cur, actor, aid, fields):
    cur.execute("""UPDATE system_announcements SET version=%s,title=%s,summary=%s,content=%s,
        revision=revision+1,updated_by=%s,updated_at=UTC_TIMESTAMP(3) WHERE id=%s""", (*fields, actor, aid))


def change_state(cur, actor, aid, state):
    cur.execute("""UPDATE system_announcements SET state=%s,revision=revision+1,updated_by=%s,
        updated_at=UTC_TIMESTAMP(3),published_by=IF(%s='published',%s,published_by),
        published_at=IF(%s='published',COALESCE(published_at,UTC_TIMESTAMP(3)),published_at)
        WHERE id=%s""", (state, actor, state, actor, state, aid))


def readership(cur, aid, offset, limit, mode):
    cur.execute("SELECT published_at FROM system_announcements WHERE id=%s", (aid,))
    row = cur.fetchone()
    if not row:
        raise DomainError('找不到公告', 404)
    if not row['published_at']:
        raise DomainError('草稿还没有阅读记录')
    source = f"""FROM users u LEFT JOIN system_announcement_reads r
        ON r.user_id=u.id AND r.announcement_id=%s WHERE {AUDIENCE}"""
    cur.execute('SELECT COUNT(*) total,COUNT(r.read_at) confirmed ' + source, (aid,))
    stats = cur.fetchone()
    clause = {'all': '', 'read': ' AND r.read_at IS NOT NULL', 'unread': ' AND r.read_at IS NULL'}[mode]
    cur.execute('SELECT u.username,u.nickname,r.read_at ' + source + clause +
                ' ORDER BY r.read_at IS NULL DESC,r.read_at DESC,u.id LIMIT %s OFFSET %s', (aid, limit, offset))
    return dict(stats, items=cur.fetchall())
