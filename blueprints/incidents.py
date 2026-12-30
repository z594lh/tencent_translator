"""异常中心同时检查功能和店铺权限。无所属店铺的事件仅管理员可见。"""
from flask import Blueprint, jsonify, request
from blueprints.user_auth import login_required, permission_required
from services.incident_center import queries, service

incidents_bp = Blueprint('incidents',__name__,url_prefix='/api/system/incidents')


@incidents_bp.after_request
def private(response):
    response.headers['Cache-Control']='no-store'
    return response


@incidents_bp.get('')
@login_required
@permission_required('incidents:page')
def listing():
    try:
        return jsonify(data=service.search(request.args))
    except (ValueError,OverflowError):
        return jsonify(message='筛选条件无效'),400


@incidents_bp.get('/<int:iid>')
@login_required
@permission_required('incidents:page')
def detail(iid):
    try:
        result = queries.detail(iid,(service.page(request.args)-1)*10,10,
                                (service.page(request.args,'log_page')-1)*10)
    except ValueError:
        return jsonify(message='分页参数无效'),400
    return jsonify(data=result) if result else (jsonify(message='异常记录不存在'),404)


@incidents_bp.post('/<int:iid>/state')
@login_required
@permission_required('incidents:page')
@permission_required('incidents:manage')
def change(iid):
    try:
        status = service.change(iid,request.get_json(silent=True),request.current_user['id'])
    except ValueError:
        return jsonify(message='处理状态、版本或备注无效'),400
    messages = {200:'处理完成',404:'异常记录不存在',409:'记录已变化，请刷新后重新确认'}
    return jsonify(message=messages[status]),status
