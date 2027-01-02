"""公告只读与个人确认、管理操作分开授权。"""
from datetime import datetime, timezone
from flask import Blueprint, jsonify, request
from blueprints.user_auth import login_required, permission_required
from services.announcements import service

announcements_bp = Blueprint('announcements', __name__, url_prefix='/api/announcements')


def _result(data):
    # 明确输出 UTC，避免被浏览器或全站日期序列化规则当作本地时间。
    if data:
        for row in data.get('items', [data]):
            for key, value in row.items():
                if isinstance(value, datetime):
                    row[key] = value.replace(tzinfo=timezone.utc).isoformat()
    response = jsonify(status='success', data=data)
    response.cache_control.no_store = True
    return response


@announcements_bp.get('/latest')
@login_required
def latest():
    return _result(service.latest(request.current_user['id']))


@announcements_bp.get('')
@login_required
def history():
    return _result(service.page(request.current_user['id'], request.args.get('page', 1)))


@announcements_bp.get('/<int:aid>')
@login_required
def detail(aid):
    return _result(service.detail(request.current_user['id'], aid))


@announcements_bp.post('/<int:aid>/receipt')
@login_required
def respond(aid):
    return _result(service.respond(request.current_user['id'], aid, request.get_json(silent=True)))


@announcements_bp.get('/admin')
@login_required
@permission_required(service.MANAGE)
def admin_list():
    return _result(service.page(request.current_user['id'], request.args.get('page', 1), admin=True))


@announcements_bp.get('/admin/<int:aid>')
@login_required
@permission_required(service.MANAGE)
def admin_detail(aid):
    return _result(service.detail(request.current_user['id'], aid, admin=True))


@announcements_bp.get('/admin/<int:aid>/readers')
@login_required
@permission_required(service.MANAGE)
def readers(aid):
    return _result(service.readership(aid, request.args.get('page', 1), request.args.get('mode', 'all')))


@announcements_bp.post('/admin')
@announcements_bp.put('/admin/<int:aid>')
@announcements_bp.post('/admin/<int:aid>/<any(publish,withdraw):action>')
@login_required
@permission_required(service.MANAGE)
def manage(aid=None, action='save'):
    return _result(service.manage(request.current_user['id'], aid, request.get_json(silent=True), action))
