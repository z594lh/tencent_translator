"""商品图片命名、文件读写及外部地址。"""
import os
import uuid
from datetime import datetime


BASE_URL = os.getenv("BASE_URL", "")


# 产品图片保存目录
PRODUCT_UPLOAD_DIR = os.path.join('static', 'products')


# 允许的图片格式
ALLOWED_IMAGE_EXTENSIONS = {'png', 'jpg', 'jpeg', 'webp', 'gif'}


def _allowed_image(filename):
    """检查文件扩展名是否允许"""
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_IMAGE_EXTENSIONS


def _save_product_image(file):
    """
    保存产品图片到本地，返回可访问的完整 URL
    :param file: werkzeug FileStorage
    :return: 完整 URL 或 None
    :raises ValueError: 文件格式不合法
    """
    if not file or file.filename == '':
        return None

    if not _allowed_image(file.filename):
        raise ValueError(f"不支持的图片格式，仅允许: {', '.join(ALLOWED_IMAGE_EXTENSIONS)}")

    ext = file.filename.rsplit('.', 1)[1].lower()
    unique_name = f"{uuid.uuid4().hex}_{int(datetime.now().timestamp())}.{ext}"
    save_path = os.path.join(PRODUCT_UPLOAD_DIR, unique_name)
    file.save(save_path)

    relative_url = f"/static/products/{unique_name}"
    return f"{BASE_URL.rstrip('/')}{relative_url}" if BASE_URL else relative_url


def _delete_image_file(image_url):
    """删除本地图片文件（建议在线程中异步调用）"""
    if not image_url:
        return
    try:
        rel = None
        base = BASE_URL.rstrip('/') if BASE_URL else ''
        if base and image_url.startswith(base + '/static/products/'):
            rel = image_url[len(base):]
        elif image_url.startswith('/static/products/'):
            rel = image_url
        if rel:
            file_path = os.path.join('.', rel.lstrip('/'))
            if os.path.exists(file_path):
                os.remove(file_path)
                print(f"[Products] 已删除旧图: {file_path}")
    except Exception as e:
        print(f"[Products] 删除旧图失败 {image_url}: {e}")


# ==================== 独立上传接口 ====================
def upload_product_image(uploads):
    """独立上传产品图片，返回完整 URL
    请求: multipart/form-data, 字段名 image
    """
    try:
        file = uploads.get('image')
        if not file:
            return ({"status": "error", "message": "未找到上传文件，字段名应为 image"}), 400

        image_url = _save_product_image(file)
        if not image_url:
            return ({"status": "error", "message": "上传失败"}), 400

        return ({
            "status": "success",
            "message": "上传成功",
            "data": {"url": image_url}
        })
    except ValueError as e:
        return ({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Products] 上传图片异常: {e}")
        return ({"status": "error", "message": str(e)}), 500
