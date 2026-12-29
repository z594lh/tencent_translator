"""验证当前人类登录会话，权限仍由 authority 按请求读取。"""
from core.database import get_db_connection


def get_user_by_token(token):
    """根据登录令牌获取用户信息"""
    if not token:
        return None
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT id, uuid, username, nickname, status,
                       avatar, email, phone, bio,
                       last_login_at, created_at
                FROM users
                WHERE login_token = %s AND token_expire > NOW() AND status = 1 AND account_type = 'human'
            """, (token,))
            return cursor.fetchone()
    finally:
        conn.close()
