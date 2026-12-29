"""根据本地引用清理未使用的 Listing 对象。"""
from integrations.oss import _get_bucket, _build_url, delete_object


def cleanup_orphan_listing_images(dry_run: bool = True) -> dict:
    """
    清理亚马逊 Listing 图片目录中的孤儿文件
    扫描 OSS 的 amazon/listing/images/ 前缀，对比数据库 amazon_listing_images 表，
    删除没有被任何 Listing 引用的图片。

    :param dry_run: True 只统计不真正删除（试运行），False 真正删除
    :return: {"success": True/False, "scanned": N, "orphan": N, "deleted": N, "errors": [...]}
    """
    import time
    from core.database import get_db_connection

    prefix = "amazon/listing/images/"
    errors = []
    scanned = 0
    orphan = 0
    deleted = 0

    try:
        bucket = _get_bucket()

        # 1. 从数据库获取所有被引用的图片 URL
        conn = get_db_connection()
        referenced_urls = set()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT media_location FROM amazon_listing_images")
                for row in cursor.fetchall():
                    url = row.get("media_location")
                    if url:
                        referenced_urls.add(url)
        finally:
            conn.close()

        # 2. 遍历 OSS 前缀下的所有文件
        marker = ""
        while True:
            result = bucket.list_objects(prefix=prefix, marker=marker, max_keys=1000)
            if not result.object_list:
                break

            for obj in result.object_list:
                scanned += 1
                # 新管理目录保留处理中和历史版本，不能因平台改写地址而当作孤儿删除。
                if obj.key.startswith(prefix + 'managed/'):
                    continue
                url = _build_url(obj.key)

                if url not in referenced_urls:
                    orphan += 1
                    if not dry_run:
                        del_result = delete_object(obj.key)
                        if del_result["success"]:
                            deleted += 1
                        else:
                            errors.append({"key": obj.key, "error": del_result["error"]})
                    # 避免请求过快
                    time.sleep(0.05)

            if not result.is_truncated:
                break
            marker = result.next_marker

        return {
            "success": True,
            "dry_run": dry_run,
            "scanned": scanned,
            "orphan": orphan,
            "deleted": deleted,
            "errors": errors
        }

    except Exception as e:
        print(f"[OSS Cleanup] 清理异常: {e}")
        return {
            "success": False,
            "dry_run": dry_run,
            "scanned": scanned,
            "orphan": orphan,
            "deleted": deleted,
            "errors": errors + [str(e)]
        }
