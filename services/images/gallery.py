"""按用户查询和维护图片记录。"""
import os
from core.database import get_db_connection


# ============== 图库接口 ==============
def get_gallery(query_args, actor):
    """获取图库列表 - 只展示当前用户或user_id为空的图片"""
    try:
        page = int(query_args.get('page', 1))
        page_size = int(query_args.get('page_size', 20))

        # 获取当前登录用户ID
        user_id = actor['id']

        try:
            conn = get_db_connection()
        except:
            return ({"status": "success", "images": [], "total": 0, "page": page, "page_size": page_size, "has_more": False})

        try:
            with conn.cursor() as cursor:
                # 只统计当前用户或user_id为空的图片
                cursor.execute(
                    "SELECT COUNT(*) as total FROM ai_images WHERE user_id = %s OR user_id IS NULL",
                    (user_id,)
                )
                total_count = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                # 只查询当前用户或user_id为空的图片
                sql = """
                    SELECT id, image_url FROM ai_images
                    WHERE user_id = %s OR user_id IS NULL
                    ORDER BY created_at DESC
                    LIMIT %s OFFSET %s
                """
                cursor.execute(sql, (user_id, page_size, offset))
                results = cursor.fetchall()

                result_images = []
                for row in results:
                    try:
                        img_id = str(row['id'])
                        url = str(row['image_url']).encode('utf-8', 'ignore').decode('utf-8')
                    except:
                        img_id = ""
                        url = ""
                    result_images.append({
                        "image_id": img_id,
                        "url": url
                    })

                return ({
                    "status": "success",
                    "images": result_images,
                    "total": total_count,
                    "page": page,
                    "page_size": page_size,
                    "has_more": (offset + len(result_images)) < total_count
                })
        finally:
            try:
                conn.close()
            except:
                pass

    except Exception:
        return ({"status": "success", "images": [], "total": 0, "page": page, "page_size": page_size, "has_more": False})


def delete_gallery_image(image_id):
    """删除图库图片"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT local_path FROM ai_images WHERE id = %s", (image_id,))
                result = cursor.fetchone()

                if not result:
                    return ({"status": "error", "message": "图片ID不存在"}), 404

                local_path = result['local_path']

                if local_path and os.path.exists(local_path):
                    os.remove(local_path)
                    print(f"✅ 已删除文件: {local_path}")
                else:
                    print(f"⚠️ 文件不存在或路径为空: {local_path}")

                cursor.execute("DELETE FROM ai_images WHERE id = %s", (image_id,))
                conn.commit()

                return ({"status": "success", "message": "删除成功"}), 200
        finally:
            conn.close()

    except Exception as e:
        print(f"删除异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500
