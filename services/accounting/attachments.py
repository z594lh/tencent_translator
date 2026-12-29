"""凭证图片保存及地址生成。"""
import os
import re
import base64
import uuid
from datetime import datetime


BASE_URL = os.getenv("BASE_URL", "")


INVOICE_UPLOAD_DIR = os.path.join('static', 'invoices')


ALLOWED_IMAGE_EXTENSIONS = {'png', 'jpg', 'jpeg', 'webp', 'gif'}


# ============================================================
# 工具: 图片/文件
# ============================================================
def allowed_file(filename):
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_IMAGE_EXTENSIONS


def save_base64_image(image_data):
    if not image_data:
        return image_data

    ext_map = {
        'image/jpeg': 'jpg', 'image/jpg': 'jpg',
        'image/png': 'png', 'image/webp': 'webp', 'image/gif': 'gif',
    }

    if image_data.startswith('data:'):
        match = re.match(r'data:([^;]+);base64,(.+)', image_data)
        if match:
            mime_type = match.group(1)
            base64_str = match.group(2)
            ext = ext_map.get(mime_type, 'jpg')
        else:
            return image_data
    else:
        base64_str = image_data
        ext = 'jpg'

    try:
        img_bytes = base64.b64decode(base64_str)
    except Exception:
        return image_data

    unique_name = f"{uuid.uuid4().hex}_{int(datetime.now().timestamp())}.{ext}"
    save_path = os.path.join(INVOICE_UPLOAD_DIR, unique_name)
    with open(save_path, 'wb') as f:
        f.write(img_bytes)

    relative_url = f"/static/invoices/{unique_name}"
    return f"{BASE_URL.rstrip('/')}{relative_url}" if BASE_URL else relative_url


# ============================================================
# 路由: 上传发票图片
# ============================================================
def upload_invoice_image(uploads):
    """
    上传发票/凭证图片（独立接口，返回图片URL）
    请求: multipart/form-data, 字段名 invoice
    """
    try:
        if 'invoice' not in uploads:
            return ({"status": "error", "message": "未找到上传文件，字段名应为 invoice"}), 400

        file = uploads['invoice']
        if file.filename == '':
            return ({"status": "error", "message": "文件名不能为空"}), 400

        if not allowed_file(file.filename):
            return ({
                "status": "error",
                "message": f"不支持的文件格式，仅允许: {', '.join(ALLOWED_IMAGE_EXTENSIONS)}"
            }), 400

        ext = file.filename.rsplit('.', 1)[1].lower()
        unique_name = f"{uuid.uuid4().hex}_{int(datetime.now().timestamp())}.{ext}"
        save_path = os.path.join(INVOICE_UPLOAD_DIR, unique_name)
        file.save(save_path)

        relative_url = f"/static/invoices/{unique_name}"
        image_url = f"{BASE_URL.rstrip('/')}{relative_url}" if BASE_URL else relative_url

        return ({"status": "success", "message": "上传成功", "data": {"url": image_url}})

    except Exception as e:
        print(f"[Transactions] 上传发票异常: {e}")
        return ({"status": "error", "message": f"上传失败: {e}"}), 500
