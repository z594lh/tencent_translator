"""AI 工作区公共 HTTP 响应，权限由具体路由显式提供。"""
from functools import wraps
from flask import Response, request
import pymysql
from blueprints.user_auth import login_required
from services.ai.workspace import access
from services.ai.core.codec import dumps
from services.listing_performance.common import DomainError


def response(value, status=200):
    """输出禁止缓存的JSON响应，不把敏感异常原文暴露到页面。"""
    return Response(dumps(value), status=status, mimetype='application/json',
                    headers={'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff'})


def protected(permission):
    def decorate(function):
        @wraps(function)
        @login_required
        def wrapped(*args, **kwargs):
            def authorize():
                if callable(permission):
                    permission()
                else:
                    access.authorize(request.current_user['id'],permission)
            try:
                authorize()
                result = function(*args, **kwargs)
                authorize()
                if isinstance(result,Response):
                    return result
                value,status=result if isinstance(result,tuple) and len(result)==2 else (result,200)
                return response({'status': 'success', 'data': value},status)
            except DomainError as error:
                return response({'status': 'error', 'message': str(error)}, error.status)
            except pymysql.MySQLError as error:
                if error.args and error.args[0] in (1054,1146):
                    return response({'status':'error','message':'AI工作区数据库结构未就绪，请先执行本轮迁移SQL；页面读取不会调用AI'},503)
                return response({'status': 'error', 'message': 'AI存储暂不可用；可能已计费或提交平台，请核对执行历史，不重复运行'}, 503)
            except Exception:
                return response({'status': 'error', 'message': 'AI流程未完成；可能已计费或提交平台，请核对执行历史，不重复运行'}, 503)
        return wrapped
    return decorate
