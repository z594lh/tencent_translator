"""
用户认证模块 - 注册、登录、登出、用户信息管理、头像上传
"""
import os
import uuid
from flask import Blueprint, request, jsonify
from datetime import datetime
from functools import wraps
from core.auth import require_login, require_permission
from core.validation import DomainError
from blueprints.shop_access import authorize
from services.permissions.sessions import get_user_by_token
from dotenv import load_dotenv

from services.permissions import accounts, preferences
from services.permissions.accounts import ALLOWED_PROFILE_FIELDS
from services.permissions.catalog import get_user_permission_codes

# 创建 Blueprint
auth_bp = Blueprint('auth', __name__, url_prefix='/api/user')

# 加载环境变量，拼接完整 URL
load_dotenv(override=True)
BASE_URL = os.getenv("BASE_URL", "")

# 头像保存目录
AVATAR_UPLOAD_DIR = os.path.join('static', 'avatars')
os.makedirs(AVATAR_UPLOAD_DIR, exist_ok=True)

# 允许的图片格式
ALLOWED_IMAGE_EXTENSIONS = {'png', 'jpg', 'jpeg', 'webp', 'gif'}


def _allowed_image(filename):
    """检查文件扩展名是否允许"""
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_IMAGE_EXTENSIONS


def _save_avatar(file):
    """
    保存头像到本地，返回可访问的完整 URL
    :param file: werkzeug FileStorage
    :return: 完整 URL 或 None
    :raises ValueError: 文件格式不合法
    """
    if not file or file.filename == '':
        return None

    if not _allowed_image(file.filename):
        raise ValueError(f"不支持的图片格式，仅允许: {', '.join(ALLOWED_IMAGE_EXTENSIONS)}")

    ext = file.filename.rsplit('.', 1)[1].lower()
    unique_name = f"avatar_{uuid.uuid4().hex}_{int(datetime.now().timestamp())}.{ext}"
    save_path = os.path.join(AVATAR_UPLOAD_DIR, unique_name)
    file.save(save_path)

    relative_url = f"/static/avatars/{unique_name}"
    return f"{BASE_URL.rstrip('/')}{relative_url}" if BASE_URL else relative_url


def _delete_avatar_file(avatar_url):
    """删除本地旧头像文件"""
    if not avatar_url:
        return
    try:
        rel = None
        base = BASE_URL.rstrip('/') if BASE_URL else ''
        if base and avatar_url.startswith(base + '/static/avatars/'):
            rel = avatar_url[len(base):]
        elif avatar_url.startswith('/static/avatars/'):
            rel = avatar_url
        if rel:
            file_path = os.path.join('.', rel.lstrip('/'))
            if os.path.exists(file_path):
                os.remove(file_path)
                print(f"[Auth] 已删除旧头像: {file_path}")
    except Exception as e:
        print(f"[Auth] 删除旧头像失败 {avatar_url}: {e}")


def login_required(f):
    @wraps(f)
    def checked(*args, **kwargs):
        try:
            authorize(request.current_user)
            return f(*args, **kwargs)
        except DomainError as error:
            return jsonify(status='error',message=str(error)), error.status
    return require_login(checked, lambda token: get_user_by_token(token))


def permission_required(code):
    return require_permission(code, lambda uid: get_user_permission_codes(uid))


# ============== 用户注册接口 ==============
@auth_bp.route('/register', methods=['POST'])
def user_register():
    """
    用户注册
    请求参数: {username: 用户名, password: 密码, nickname: 昵称}
    """
    try:
        data = request.get_json()
        if not data:
            return jsonify({"status": "error", "message": "请求数据不能为空"}), 400

        username = data.get('username', '').strip()
        password = data.get('password', '').strip()
        nickname = data.get('nickname', '').strip()

        # 参数验证
        if not username:
            return jsonify({"status": "error", "message": "用户名不能为空"}), 400
        if not password:
            return jsonify({"status": "error", "message": "密码不能为空"}), 400
        if len(username) < 3 or len(username) > 50:
            return jsonify({"status": "error", "message": "用户名长度需在3-50个字符之间"}), 400
        if len(password) < 6:
            return jsonify({"status": "error", "message": "密码长度至少6个字符"}), 400

        return accounts.register(username, password, nickname)

    except Exception as e:
        print(f"注册异常: {str(e)}")
        return jsonify({"status": "error", "message": f"注册失败: {str(e)}"}), 500


# ============== 用户登录接口 ==============
@auth_bp.route('/login', methods=['POST'])
def user_login():
    """
    用户登录
    请求参数: {username: 用户名, password: 密码}
    返回: {token: 登录令牌, user: 用户信息}
    """
    try:
        data = request.get_json()
        if not data:
            return jsonify({"status": "error", "message": "请求数据不能为空"}), 400

        username = data.get('username', '').strip()
        password = data.get('password', '').strip()

        if not username or not password:
            return jsonify({"status": "error", "message": "用户名和密码不能为空"}), 400

        ip = request.headers.get('X-Forwarded-For', request.remote_addr)
        return accounts.login(username, password, ip)

    except Exception as e:
        print(f"登录异常: {str(e)}")
        return jsonify({"status": "error", "message": f"登录失败: {str(e)}"}), 500


# ============== 用户登出接口 ==============
@auth_bp.route('/logout', methods=['POST'])
@login_required
def user_logout():
    """用户登出，清除登录令牌"""
    try:
        user = request.current_user
        return accounts.logout(user)
    except Exception as e:
        print(f"登出异常: {str(e)}")
        return jsonify({"status": "error", "message": f"登出失败: {str(e)}"}), 500


# ============== 获取当前用户信息接口 ==============
@auth_bp.route('/preferences', methods=['GET', 'PATCH'])
@login_required
def user_preferences():
    """仅操作登录人自己的工作区，偏好不能授予访问权限。"""
    uid = request.current_user['id']
    if request.method == 'PATCH':
        if request.content_length and request.content_length > 4096:
            raise DomainError('偏好设置内容过长')
        values = preferences.save(uid, request.get_json(silent=True))
    else:
        values = preferences.read(uid)
    response = jsonify(status='success', data=values)
    response.headers['Cache-Control'] = 'private, no-store'
    return response


@auth_bp.route('/profile', methods=['GET'])
@login_required
def user_profile():
    """获取当前登录用户信息（含权限列表）"""
    user = request.current_user
    permissions = get_user_permission_codes(user['id'])
    return jsonify({
        "status": "success",
        "data": {
            "uuid": user['uuid'],
            "username": user['username'],
            "nickname": user['nickname'],
            "avatar": user.get('avatar') or '',
            "email": user.get('email') or '',
            "phone": user.get('phone') or '',
            "bio": user.get('bio') or '',
            "last_login_at": user.get('last_login_at'),
            "created_at": user.get('created_at'),
            "permissions": permissions
        }
    })


# ============== 修改用户资料接口 ==============
@auth_bp.route('/profile', methods=['PUT'])
@login_required
def update_profile():
    """
    修改当前用户资料
    支持字段: nickname(昵称), email(邮箱), phone(手机号), bio(个人简介)
    请求参数示例: {"nickname": "新昵称", "email": "test@example.com"}
    """
    try:
        data = request.get_json()
        if not data:
            return jsonify({"status": "error", "message": "请求数据不能为空"}), 400

        # 过滤出允许修改的字段
        updates = {}
        for field in ALLOWED_PROFILE_FIELDS:
            if field in data:
                val = data[field]
                if isinstance(val, str):
                    val = val.strip()
                updates[field] = val

        if not updates:
            return jsonify({"status": "error", "message": "没有可更新的字段"}), 400

        # 字段格式校验
        if 'nickname' in updates and not updates['nickname']:
            return jsonify({"status": "error", "message": "昵称不能为空"}), 400
        if 'email' in updates:
            email = updates['email']
            if email and len(email) > 100:
                return jsonify({"status": "error", "message": "邮箱长度不能超过100个字符"}), 400
        if 'phone' in updates:
            phone = updates['phone']
            if phone and len(phone) > 20:
                return jsonify({"status": "error", "message": "手机号长度不能超过20个字符"}), 400
        if 'bio' in updates:
            bio = updates['bio']
            if bio and len(bio) > 500:
                return jsonify({"status": "error", "message": "个人简介长度不能超过500个字符"}), 400

        user = request.current_user
        return accounts.update_profile(user, updates)
    except Exception as e:
        print(f"修改资料异常: {str(e)}")
        return jsonify({"status": "error", "message": f"修改失败: {str(e)}"}), 500


# ============== 头像上传接口 ==============
@auth_bp.route('/profile/avatar', methods=['POST'])
@login_required
def upload_avatar():
    """
    上传/修改用户头像
    请求: multipart/form-data, 字段名 avatar
    返回: {url: 头像完整URL}
    """
    try:
        file = request.files.get('avatar')
        if not file:
            return jsonify({"status": "error", "message": "未找到上传文件，字段名应为 avatar"}), 400

        # 保存新头像
        avatar_url = _save_avatar(file)
        if not avatar_url:
            return jsonify({"status": "error", "message": "头像保存失败"}), 400

        user = request.current_user
        old_avatar = accounts.replace_avatar(user, avatar_url)
        # 删除旧头像文件
        if old_avatar and old_avatar != avatar_url:
            _delete_avatar_file(old_avatar)

        return jsonify({
            "status": "success",
            "message": "头像上传成功",
            "data": {"url": avatar_url}
        })
    except ValueError as e:
        return jsonify({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"上传头像异常: {str(e)}")
        return jsonify({"status": "error", "message": f"上传失败: {str(e)}"}), 500


# ============== 修改密码接口 ==============
@auth_bp.route('/password', methods=['PUT'])
@login_required
def change_password():
    """修改密码"""
    try:
        data = request.get_json()
        if not data:
            return jsonify({"status": "error", "message": "请求数据不能为空"}), 400

        old_password = data.get('old_password', '').strip()
        new_password = data.get('new_password', '').strip()

        if not old_password or not new_password:
            return jsonify({"status": "error", "message": "原密码和新密码不能为空"}), 400
        if len(new_password) < 6:
            return jsonify({"status": "error", "message": "新密码长度至少6个字符"}), 400

        user = request.current_user
        return accounts.change_password(user, old_password, new_password)
    except Exception as e:
        print(f"修改密码异常: {str(e)}")
        return jsonify({"status": "error", "message": f"修改失败: {str(e)}"}), 500
