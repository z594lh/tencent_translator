"""按原有字段读取店铺账号，调用方不得直接返回密钥。"""
from typing import List, Optional, Dict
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
                   g.proxy_url, g.{api}_client_id AS client_id,
                   g.{api}_client_secret AS client_secret, s.{api}_refresh_token AS refresh_token
            FROM amazon_shops s
            LEFT JOIN amazon_credential_groups g ON g.id=s.credential_group_id AND g.status=1
            WHERE s.id=%s AND s.status=1
        """, (shop_id,))
        return cursor.fetchone()


def binding_candidates(cursor, group_id):
    """新建时只允许自动选择唯一启用组。锁定候选直到店铺写入完成。"""
    query = "SELECT id FROM amazon_credential_groups WHERE status=1"
    if group_id is not None:
        query += " AND id=%s"
    cursor.execute(query + " ORDER BY id LIMIT 2 FOR UPDATE", (group_id,) if group_id is not None else ())
    return [row["id"] for row in cursor.fetchall()]


def get_shop_by_id(shop_id: int) -> Optional[Dict]:
    """根据 ID 查询单个店铺信息"""
    if not shop_id:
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
                WHERE status = 1
                ORDER BY id
            """)
            return cursor.fetchall()
    finally:
        conn.close()


def set_ads_profile(shop_id, profile_id):
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("UPDATE amazon_shops SET ads_profile_id=%s WHERE id=%s", (profile_id, shop_id))
        conn.commit()
    finally:
        conn.close()
