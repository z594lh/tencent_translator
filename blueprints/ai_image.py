"""
AI生图模块 - 文生图、图生图、图库管理
"""
from flask import Blueprint, request

# 导入登录验证装饰器
from blueprints.user_auth import login_required, permission_required

# 导入AI服务

# 创建 Blueprint
from services.images import gallery
from services.images import generation

ai_image_bp = Blueprint('ai_image', __name__, url_prefix='/api/ai')


# ============== AI模型路由分发器 ==============


@ai_image_bp.route('/chat-image', methods=['POST'])
@login_required
@permission_required('ai_image:create')
def chat_image_endpoint():
    return generation.chat_image_endpoint(request.get_json, request.current_user)


@ai_image_bp.route('/edit-image-v2', methods=['POST'])
@login_required
@permission_required('ai_image:create')
def unified_edit_image_endpoint():
    return generation.unified_edit_image_endpoint(request.get_json, request.current_user)


@ai_image_bp.route('/edit-image-test', methods=['POST'])
@login_required
@permission_required('ai_image:create')
def edit_image_test_endpoint():
    return generation.edit_image_test_endpoint(request.get_json)


@ai_image_bp.route('/gallery', methods=['GET'])
@login_required
@permission_required('ai_image:page')
def get_gallery():
    return gallery.get_gallery(request.args, request.current_user)


@ai_image_bp.route('/gallery/<image_id>', methods=['DELETE'])
@login_required
@permission_required('ai_image:delete')
def delete_gallery_image(image_id):
    return gallery.delete_gallery_image(image_id)
