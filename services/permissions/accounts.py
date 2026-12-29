"""人类账号的注册、会话和个人资料写入。"""
from datetime import datetime, timedelta
import hashlib
import secrets
import uuid

from core.database import get_db_connection
from services.permissions.catalog import get_user_permission_codes


ALLOWED_PROFILE_FIELDS = ['nickname', 'email', 'phone', 'bio']


def hash_password(password):
    """使用 SHA256 加密密码"""
    return hashlib.sha256(password.encode('utf-8')).hexdigest()


def generate_token():
    """生成安全的登录令牌"""
    return secrets.token_urlsafe(32)


def register(username, password, nickname):
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            # 检查用户名是否已存在
            cursor.execute("SELECT id FROM users WHERE username = %s", (username,))
            if cursor.fetchone():
                return {"status": "error", "message": "用户名已被注册"}, 409

            # 生成用户UUID和加密密码
            user_uuid = str(uuid.uuid4())
            hashed_pwd = hash_password(password)

            # 插入新用户
            cursor.execute("""
                INSERT INTO users (uuid, username, password, nickname, status)
                VALUES (%s, %s, %s, %s, 1)
            """, (user_uuid, username, hashed_pwd, nickname or username))
            conn.commit()

            return {
                "status": "success",
                "message": "注册成功",
                "data": {
                    "uuid": user_uuid,
                    "username": username,
                    "nickname": nickname or username
                }
            }, 201
    finally:
        conn.close()


def login(username, password, ip):
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            # 查询用户
            cursor.execute("""
                SELECT id, uuid, username, nickname, password, status, account_type,
                       avatar, email, phone, bio
                FROM users WHERE username = %s
            """, (username,))
            user = cursor.fetchone()

            if not user:
                return {"status": "error", "message": "用户名或密码错误"}, 401

            if user['account_type'] != 'human':
                return {"status": "error", "message": "AI 系统账号不支持登录"}, 403
            if user['status'] != 1:
                return {"status": "error", "message": "账号已被禁用"}, 403

            # 验证密码
            if hash_password(password) != user['password']:
                return {"status": "error", "message": "用户名或密码错误"}, 401

            # 生成登录令牌 (30天有效期)
            token = generate_token()
            expire_time = datetime.now() + timedelta(days=30)

            # 更新登录信息
            cursor.execute("""
                UPDATE users
                SET login_token = %s, token_expire = %s, last_login_at = NOW(), last_login_ip = %s
                WHERE id = %s
            """, (token, expire_time, ip, user['id']))
            conn.commit()

            # 查询用户权限码列表
            user_permissions = get_user_permission_codes(user['id'])

            return {
                "status": "success",
                "message": "登录成功",
                "data": {
                    "token": token,
                    "expire": expire_time.strftime("%Y-%m-%d %H:%M:%S"),
                    "user": {
                        "uuid": user['uuid'],
                        "username": user['username'],
                        "nickname": user['nickname'],
                        "avatar": user['avatar'] or '',
                        "email": user['email'] or '',
                        "phone": user['phone'] or '',
                        "bio": user['bio'] or ''
                    },
                    "permissions": user_permissions
                }
            }
    finally:
        conn.close()


def logout(user):
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                UPDATE users SET login_token = NULL, token_expire = NULL WHERE id = %s
            """, (user['id'],))
            conn.commit()
            return {"status": "success", "message": "登出成功"}
    finally:
        conn.close()


def update_profile(user, updates):
    if not updates or set(updates).difference(ALLOWED_PROFILE_FIELDS):
        raise ValueError("无效的资料字段")
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            # 检查邮箱是否已被其他用户使用
            if 'email' in updates and updates['email']:
                cursor.execute(
                    "SELECT id FROM users WHERE email = %s AND id != %s",
                    (updates['email'], user['id'])
                )
                if cursor.fetchone():
                    return {"status": "error", "message": "该邮箱已被其他账号绑定"}, 409

            # 构建动态 UPDATE SQL
            fields = list(updates.keys())
            sql = "UPDATE users SET " + ", ".join([f"{f} = %s" for f in fields]) + " WHERE id = %s"
            params = [updates[f] for f in fields] + [user['id']]
            cursor.execute(sql, tuple(params))
            conn.commit()

            return {
                "status": "success",
                "message": "修改成功",
                "data": updates
            }
    finally:
        conn.close()


def replace_avatar(user, avatar_url):
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            # 获取旧头像用于删除
            cursor.execute("SELECT avatar FROM users WHERE id = %s", (user['id'],))
            row = cursor.fetchone()
            old_avatar = row['avatar'] if row else None

            # 更新数据库
            cursor.execute("UPDATE users SET avatar = %s WHERE id = %s", (avatar_url, user['id']))
            conn.commit()

            return old_avatar
    finally:
        conn.close()


def change_password(user, old_password, new_password):
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            # 验证原密码
            cursor.execute("SELECT password FROM users WHERE id = %s", (user['id'],))
            result = cursor.fetchone()
            if hash_password(old_password) != result['password']:
                return {"status": "error", "message": "原密码错误"}, 401

            # 更新密码
            cursor.execute("UPDATE users SET password = %s WHERE id = %s",
                           (hash_password(new_password), user['id']))
            conn.commit()
            return {"status": "success", "message": "密码修改成功"}
    finally:
        conn.close()
