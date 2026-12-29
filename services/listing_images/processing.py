"""商品图片对象路径、签名、校验与预览。"""
import hashlib
import io
import re
import base64
from urllib.parse import quote
from PIL import Image, ImageOps, UnidentifiedImageError


def image_signature(image):
    """轻量图像特征只用于候选图相似比对，不作为Amazon官方处理状态。"""
    image = ImageOps.exif_transpose(image).convert('RGB')
    colors = base64.b64encode(image.resize((8, 8)).tobytes()).decode('ascii')
    values = list(image.convert('L').resize((17, 16)).tobytes())
    bits = ''.join('1' if values[y * 17 + x] > values[y * 17 + x + 1] else '0' for y in range(16) for x in range(16))
    return {'colors': colors, 'dhash': f'{int(bits, 2):064x}'}


def listing_image_prefix(shop_id, marketplace_id, sku, position):
    """SKU保持可辨识，特殊字符编码，避免多店或目录穿越碰撞。"""
    if not str(shop_id).isdigit() or int(shop_id) < 1:
        raise ValueError('上传图片必须指定有效店铺')
    if not isinstance(marketplace_id, str) or not re.fullmatch(r'[A-Z0-9]{8,30}', marketplace_id):
        raise ValueError('图片站点无效')
    if not isinstance(sku, str) or not sku.strip() or len(sku) > 200:
        raise ValueError('图片SKU无效')
    if position not in ('MAIN', 'SWCH', *[f'PT{i:02d}' for i in range(1, 9)]):
        raise ValueError('图片位置须为MAIN、PT01～PT08或SWCH')
    sku_folder = quote(sku, safe='-_').replace('.', '%2E')
    return f'amazon/listing/images/managed/{int(shop_id)}/{marketplace_id}/{sku_folder}/{position}/'


def prepare_listing_image(data):
    """共用真实字节校验与预览生成；直传完成时也执行同一套检查。"""
    if not data or len(data) > 10 * 1024 * 1024:
        raise ValueError('图片须大于0且不超过10MB')
    try:
        with Image.open(io.BytesIO(data)) as image:
            image.verify()
        with Image.open(io.BytesIO(data)) as image:
            if image.format not in ('JPEG', 'PNG') or getattr(image, 'n_frames', 1) != 1:
                raise ValueError('本版仅支持静态JPEG和PNG图片')
            if image.width * image.height > 40000000 or min(image.size) < 100:
                raise ValueError('图片尺寸须至少100像素，且不超过4000万像素；平台类目规则另行校验')
            extension = '.jpg' if image.format == 'JPEG' else '.png'
            mime = 'image/jpeg' if extension == '.jpg' else 'image/png'
            width, height = image.size
            # 原图字节不转换；只为ERP生成独立小预览，避免反复下载原图。
            preview = ImageOps.exif_transpose(image).convert('RGB')
            signature = image_signature(preview)
            preview.thumbnail((320, 320))
            buffer = io.BytesIO()
            preview.save(buffer, 'JPEG', quality=72, optimize=True)
    except (UnidentifiedImageError, OSError, Image.DecompressionBombError):
        raise ValueError('无法读取图片，文件损坏或不是有效图片') from None
    return {'extension': extension, 'mime': mime, 'width': width, 'height': height,
            'signature': signature, 'preview': buffer.getvalue(), 'sha256': hashlib.sha256(data).hexdigest()}
