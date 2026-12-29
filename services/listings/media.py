"""刊登图片清理，保留引用检查。"""
from core.database import get_db_connection


def delete_listing_image(read_json):
    """
    删除 OSS 上的 Listing 图片
    请求方式: application/json
    字段（二选一）:
        oss_key - OSS 对象键
        url     - 完整 HTTPS URL
    """
    try:
        data = read_json() or {}
        oss_key = data.get('oss_key', '').strip()
        url = data.get('url', '').strip()

        # Listing槽位移除不等于删源文件；新版管理目录保留处理中及历史版本。
        from urllib.parse import unquote, urlparse
        from integrations.oss import _build_url
        if url and urlparse(url).netloc != urlparse(_build_url('')).netloc:
            return ({'status': 'error', 'message': '只允许删除当前OSS来源的旧图片文件'}), 409
        candidate = oss_key or unquote(urlparse(url).path.lstrip('/'))
        if any(part in ('.', '..') for part in unquote(candidate).replace('\\', '/').split('/')):
            return ({'status': 'error', 'message': '图片文件路径无效'}), 400
        if not candidate.startswith('amazon/listing/images/') or candidate.startswith('amazon/listing/images/managed/'):
            return ({'status': 'error', 'message': '不能从此入口删除管理目录原图或其他业务文件；移除图片请在图片编辑区保存'}), 409

        check = get_db_connection()
        try:
            with check.cursor() as cursor:
                cursor.execute('SELECT 1 FROM amazon_listing_images WHERE media_location IN (%s,%s) LIMIT 1', (url, _build_url(candidate)))
                if cursor.fetchone():
                    return ({'status': 'error', 'message': '该旧图片仍被Listing引用，未删除源文件'}), 409
        finally:
            check.close()

        if not oss_key and not url:
            return ({"status": "error", "message": "缺少参数: 请提供 oss_key 或 url"}), 400

        from integrations.oss import delete_object, delete_object_by_url

        if oss_key:
            result = delete_object(oss_key)
        else:
            result = delete_object_by_url(url)

        if not result.get('success'):
            return ({
                "status": "error",
                "message": result.get('error', '删除失败')
            }), 500

        return ({
            "status": "success",
            "message": "图片删除成功"
        })

    except Exception as e:
        print(f"[Amazon Listing] 图片删除异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500


def cleanup_listing_images(read_json):
    """
    清理 OSS 中未被任何 Listing 引用的孤儿图片（兜底机制）
    请求体可选:
        dry_run - 默认 true，只统计不真正删除
    """
    try:
        data = read_json() or {}
        dry_run = data.get('dry_run', True)

        if isinstance(dry_run, str):
            dry_run = dry_run.lower() not in ('false', '0', 'no', 'off')

        from services.listing_images.cleanup import cleanup_orphan_listing_images

        result = cleanup_orphan_listing_images(dry_run=bool(dry_run))

        if not result.get('success'):
            return ({
                "status": "error",
                "message": "清理过程发生异常",
                "data": result
            }), 500

        return ({
            "status": "success",
            "message": f"扫描完成: 共扫描 {result['scanned']} 个文件，发现 {result['orphan']} 个孤儿文件" +
                       (f"，已删除 {result['deleted']} 个" if not dry_run else "（试运行，未删除）"),
            "data": result
        })

    except Exception as e:
        print(f"[Amazon Listing] 清理异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500
