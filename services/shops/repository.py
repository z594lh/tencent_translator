"""按原有字段读取店铺账号，调用方不得直接返回密钥。"""
from typing import List, Optional, Dict
from services.permissions.shop_scope import current
from core.database import get_db_connection


# 店铺查询统一列（含凭证组关联与广告字段）
_SHOP_COLUMNS = """
    id, credential_group_id, shop_name, seller_id,
    sp_refresh_token, ads_refresh_token, ads_profile_id,
    marketplace_id, region, status, is_default
"""


def authorization_row(shop_id: int, api: str) -> Optional[Dict]:
    """一次查询取得同一绑定下的店铺和应用。列名前缀只允许内部固定值。"""
    if api not in ("sp", "ads"):
        raise ValueError("未知 Amazon 授权类型")
    with get_db_connection() as conn, conn.cursor() as cursor:
        cursor.execute(f"""
            SELECT s.id, s.shop_name, s.region, s.marketplace_id, s.seller_id,
                   s.credential_group_id, s.ads_profile_id, g.id AS active_group_id,
                   g.proxy_url,COALESCE(n.proxy_ref,o.proxy_ref) AS proxy_ref,
                   o.sp_mode,o.ads_mode,g.{api}_client_id AS client_id,
                   g.{api}_client_secret AS client_secret, s.{api}_refresh_token AS refresh_token
            FROM amazon_shops s
            LEFT JOIN amazon_credential_groups g ON g.id=s.credential_group_id AND g.status=1
            LEFT JOIN amazon_application_options o ON o.group_id=g.id
            LEFT JOIN amazon_shop_routes n ON n.shop_id=s.id
            WHERE s.id=%s AND s.status=1
        """, (shop_id,))
        return cursor.fetchone()


def get_shop_by_id(shop_id: int) -> Optional[Dict]:
    """根据 ID 查询单个店铺信息"""
    if not current().allows(shop_id) or not shop_id:
        return None
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(f"""
                SELECT {_SHOP_COLUMNS}
                FROM amazon_shops
                WHERE id = %s AND status = 1
                LIMIT 1
            """, (shop_id,))
            return cursor.fetchone()
    finally:
        conn.close()


def get_all_active_shops() -> List[Dict]:
    """查询所有启用的店铺"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(f"""
                SELECT {_SHOP_COLUMNS}
                FROM amazon_shops
                WHERE status = 1 AND {current().condition('id')}
                ORDER BY id
            """)
            return cursor.fetchall()
    finally:
        conn.close()


def active_options(cur):
    cur.execute("""SELECT id, shop_name, seller_id, marketplace_id, region, is_default
                   FROM amazon_shops WHERE status=1 AND """ + current().condition("id") + " ORDER BY id")
    return list(cur.fetchall())


def shop_rows(cur, shop_id=None):
    """管理页面只取配置标志，不将授权凭据交给序列化层。"""
    cur.execute("""
        SELECT s.id,s.shop_name,s.seller_id,s.marketplace_id,s.region,s.status,s.is_default,
               s.created_at,s.updated_at,s.credential_group_id,s.ads_profile_id,g.group_name,n.proxy_ref,o.proxy_ref AS group_route,
               (COALESCE(TRIM(s.sp_refresh_token),'') <> '') AS sp_authorized,
               (COALESCE(TRIM(s.ads_refresh_token),'') <> '') AS ads_authorized,
               COALESCE(g.status,0) AS group_active,
               (g.status <=> 1 AND COALESCE(TRIM(g.sp_client_id),'') <> ''
                 AND COALESCE(TRIM(g.sp_client_secret),'') <> '') AS sp_app,
               (g.status <=> 1 AND COALESCE(TRIM(g.ads_client_id),'') <> ''
                 AND COALESCE(TRIM(g.ads_client_secret),'') <> '') AS ads_app
        FROM amazon_shops s LEFT JOIN amazon_credential_groups g ON g.id=s.credential_group_id
        LEFT JOIN amazon_application_options o ON o.group_id=g.id
        LEFT JOIN amazon_shop_routes n ON n.shop_id=s.id
    """ + ' WHERE ' + current().condition('s.id') + (' AND s.id=%s' if shop_id is not None else ' ORDER BY s.is_default DESC,s.status DESC,s.id'),
        (shop_id,) if shop_id is not None else ())
    return list(cur.fetchall())


def group_options(cur):
    cur.execute("""SELECT id,group_name,o.proxy_ref,
        (COALESCE(TRIM(sp_client_id),'') <> '' AND COALESCE(TRIM(sp_client_secret),'') <> '') AS sp_app,
        (COALESCE(TRIM(ads_client_id),'') <> '' AND COALESCE(TRIM(ads_client_secret),'') <> '') AS ads_app
        FROM amazon_credential_groups g LEFT JOIN amazon_application_options o ON o.group_id=g.id WHERE status=1 ORDER BY id""")
    return list(cur.fetchall())


def sp_groups(cur, group_id, lock=False):
    cur.execute("""SELECT id,sp_client_id AS client_id,sp_client_secret AS client_secret,proxy_url,
               o.proxy_ref,o.sp_mode FROM amazon_credential_groups g
        LEFT JOIN amazon_application_options o ON o.group_id=g.id WHERE status=1""" + (' AND id=%s' if group_id else '') +
        ' ORDER BY id LIMIT 2' + (' FOR UPDATE' if lock else ''), (group_id,) if group_id else ())
    return list(cur.fetchall())


def snapshot(cur, shop_id, lock=False):
    cur.execute(f"SELECT {_SHOP_COLUMNS} FROM amazon_shops WHERE id=%s" +
                (' FOR UPDATE' if lock else ''), (shop_id,))
    row = cur.fetchone()
    if row:
        cur.execute('SELECT proxy_ref FROM amazon_shop_routes WHERE shop_id=%s' +
                    (' FOR UPDATE' if lock else ''), (shop_id,))
        row['proxy_ref'] = (cur.fetchone() or {}).get('proxy_ref')
    return row


def set_route(cur, shop_id, route, actor):
    if route:
        cur.execute("""INSERT INTO amazon_shop_routes(shop_id,proxy_ref,updated_by) VALUES (%s,%s,%s)
            ON DUPLICATE KEY UPDATE proxy_ref=VALUES(proxy_ref),updated_by=VALUES(updated_by)""",
                    (shop_id,route,actor))
    else:
        cur.execute('DELETE FROM amazon_shop_routes WHERE shop_id=%s', (shop_id,))


def duplicate(cur, seller, market):
    cur.execute("SELECT id FROM amazon_shops WHERE seller_id=%s AND marketplace_id=%s", (seller, market))
    return cur.fetchone()


def insert(cur, shop):
    cur.execute("""INSERT INTO amazon_shops
        (shop_name, seller_id, marketplace_id, region, credential_group_id, sp_refresh_token, status, is_default)
        VALUES (%(shop_name)s,%(seller_id)s,%(marketplace_id)s,%(region)s,%(credential_group_id)s,
                %(sp_refresh_token)s,%(status)s,0)""", shop)
    return cur.lastrowid


def update(cur, shop):
    cur.execute("""UPDATE amazon_shops SET shop_name=%(shop_name)s,
        sp_refresh_token=%(sp_refresh_token)s,status=%(status)s WHERE id=%(id)s""", shop)


def select_default(cur, shop_id):
    cur.execute("UPDATE amazon_shops SET is_default=(id=%s) WHERE is_default=1 OR id=%s", (shop_id, shop_id))


def disable(cur, shop_id):
    cur.execute("UPDATE amazon_shops SET status=0 WHERE id=%s", (shop_id,))
    cur.execute("DELETE FROM ads_oauth_states WHERE shop_id=%s", (shop_id,))



def applications(cur, group_id=None, lock=False):
    cur.execute("""SELECT g.id,g.group_name,g.group_code,g.status,g.sp_client_id,g.ads_client_id,
        g.sp_client_secret,g.ads_client_secret,g.proxy_url,o.proxy_ref,
        COALESCE(o.sp_mode,'private') AS sp_mode,COALESCE(o.ads_mode,'direct') AS ads_mode,
        COALESCE(o.version,0) AS version,COALESCE(o.updated_at,g.updated_at) AS updated_at
        FROM amazon_credential_groups g LEFT JOIN amazon_application_options o ON o.group_id=g.id"""
        + (' WHERE g.id=%s' if group_id else '') + ' ORDER BY g.id' + (' FOR UPDATE' if lock else ''),
        (group_id,) if group_id else ())
    return list(cur.fetchall())


def bound_shops(cur, group_id=None, lock=False):
    # 维护单个应用时才取授权快照，列表不触碰店铺令牌。
    fields = _SHOP_COLUMNS if group_id else 'id,credential_group_id,shop_name,marketplace_id,status'
    cur.execute(f'SELECT {fields} FROM amazon_shops' +
                (' WHERE credential_group_id=%s' if group_id else '') + ' ORDER BY id' +
                (' FOR UPDATE' if lock else ''), (group_id,) if group_id else ())
    rows = list(cur.fetchall())
    if group_id and rows:
        cur.execute('SELECT shop_id,proxy_ref FROM amazon_shop_routes WHERE shop_id IN %s' +
                    (' FOR UPDATE' if lock else ''), ([r['id'] for r in rows],))
        routes = {r['shop_id']:r['proxy_ref'] for r in cur.fetchall()}
        for row in rows:
            row['proxy_ref'] = routes.get(row['id'])
    return rows


def new_group(cur, name, code):
    cur.execute('INSERT INTO amazon_credential_groups(group_name,group_code,status) VALUES (%s,%s,0)', (name,code))
    return cur.lastrowid


def write_group(cur, group):
    cur.execute("""UPDATE amazon_credential_groups SET group_name=%(group_name)s,
            sp_client_id=%(sp_client_id)s,sp_client_secret=%(sp_client_secret)s,
            ads_client_id=%(ads_client_id)s,ads_client_secret=%(ads_client_secret)s,
            status=%(status)s WHERE id=%(id)s""", group)
    cur.execute("""INSERT INTO amazon_application_options(group_id,updated_by,proxy_ref)
                   VALUES (%(id)s,%(actor)s,%(proxy_ref)s)
                   ON DUPLICATE KEY UPDATE updated_by=VALUES(updated_by),proxy_ref=VALUES(proxy_ref),
                   version=version+1""", group)
