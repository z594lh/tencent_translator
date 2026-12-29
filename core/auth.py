"""HTTP 身份校验。令牌解析与权限查询由应用入口提供，不绑定业务模块。"""
from functools import wraps
from flask import request, jsonify


def require_login(f, resolve):
    """登录验证装饰器"""
    @wraps(f)
    def decorated_function(*args, **kwargs):
        token = request.headers.get('Authorization')
        if token and token.startswith('Bearer '):
            token = token[7:]
        if not token:
            return jsonify({"status": "error", "message": "请先登录"}), 401
        user = resolve(token)
        if not user:
            return jsonify({"status": "error", "message": "登录已过期，请重新登录"}), 401
        request.current_user = user
        return f(*args, **kwargs)
    return decorated_function


def require_permission(code, permissions):
    """权限校验装饰器（需配合 @login_required 使用）
     用法: @permission_required('transactions:create')
    """
    def decorator(f):
        @wraps(f)
        def decorated_function(*args, **kwargs):
            user = getattr(request, 'current_user', None)
            if not user:
                return jsonify({"status": "error", "message": "请先登录"}), 401
            codes = permissions(user['id'])
            if code not in codes:
                return jsonify({"status": "error", "message": "无权限执行此操作"}), 403
            return f(*args, **kwargs)
        return decorated_function
    return decorator
