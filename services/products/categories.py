"""商品分类查询和维护。"""
from core.database import get_db_connection


def list_product_categories(query_args):
    """查询产品分类列表（支持分页、关键字搜索）"""
    try:
        keyword = query_args.get('keyword', '').strip() or None
        page = int(query_args.get('page', 1))
        page_size = int(query_args.get('page_size', 20))

        if page < 1:
            page = 1
        if page_size < 1 or page_size > 500:
            page_size = 20

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                conditions = ["1=1"]
                params = []

                if keyword:
                    conditions.append(
                        "(category LIKE %s OR category_cn LIKE %s)"
                    )
                    like_val = f"%{keyword}%"
                    params.extend([like_val, like_val])

                where_clause = " AND ".join(conditions)

                cursor.execute(
                    f"SELECT COUNT(*) as total FROM category_commission_rates WHERE {where_clause}",
                    tuple(params)
                )
                total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                sql = f"""
                    SELECT id, category, category_cn, commission_rate, marketplace_id
                    FROM category_commission_rates
                    WHERE {where_clause}
                    ORDER BY id DESC
                    LIMIT %s OFFSET %s
                """
                cursor.execute(sql, tuple(params + [page_size, offset]))
                rows = cursor.fetchall()

                return ({
                    "status": "success",
                    "data": {
                        "list": rows,
                        "total": total,
                        "page": page,
                        "page_size": page_size
                    }
                })
        finally:
            conn.close()
    except Exception as e:
        print(f"[Products] 查询分类列表异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def get_product_category(category_id):
    """查询单个分类详情"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT id, category, category_cn, commission_rate, marketplace_id
                    FROM category_commission_rates WHERE id = %s
                """, (category_id,))
                row = cursor.fetchone()
                if not row:
                    return ({"status": "error", "message": "分类不存在"}), 404
                return ({"status": "success", "data": row})
        finally:
            conn.close()
    except Exception as e:
        print(f"[Products] 查询分类详情异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def create_product_category(read_json):
    """创建分类"""
    try:
        data = read_json() or {}
        category = data.get('category', '').strip()
        category_cn = data.get('category_cn', '').strip() or None
        commission_rate = data.get('commission_rate')

        if not category:
            return ({"status": "error", "message": "类目英文名不能为空"}), 400
        if commission_rate is None:
            return ({"status": "error", "message": "佣金比例不能为空"}), 400

        try:
            commission_rate = float(commission_rate)
        except (ValueError, TypeError):
            return ({"status": "error", "message": "佣金比例必须是数字"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO category_commission_rates (category, category_cn, commission_rate)
                    VALUES (%s, %s, %s)
                """, (category, category_cn, commission_rate))
                conn.commit()
                new_id = cursor.lastrowid
                return ({"status": "success", "message": "创建成功", "data": {"id": new_id}})
        finally:
            conn.close()
    except Exception as e:
        print(f"[Products] 创建分类异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def update_product_category(read_json, category_id):
    """更新分类"""
    try:
        data = read_json() or {}
        category = data.get('category', '').strip()
        category_cn = data.get('category_cn', '').strip() or None
        commission_rate = data.get('commission_rate')

        if not category:
            return ({"status": "error", "message": "类目英文名不能为空"}), 400
        if commission_rate is None:
            return ({"status": "error", "message": "佣金比例不能为空"}), 400

        try:
            commission_rate = float(commission_rate)
        except (ValueError, TypeError):
            return ({"status": "error", "message": "佣金比例必须是数字"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    UPDATE category_commission_rates
                    SET category=%s, category_cn=%s, commission_rate=%s
                    WHERE id = %s
                """, (category, category_cn, commission_rate, category_id))
                conn.commit()
                if cursor.rowcount == 0:
                    return ({"status": "error", "message": "分类不存在"}), 404
                return ({"status": "success", "message": "更新成功"})
        finally:
            conn.close()
    except Exception as e:
        print(f"[Products] 更新分类异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def delete_product_category(category_id):
    """删除分类（有产品引用时禁止删除）"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id FROM products WHERE category_id = %s LIMIT 1", (category_id,))
                if cursor.fetchone():
                    return ({"status": "error", "message": "该分类下存在产品，无法删除"}), 400

                cursor.execute("DELETE FROM category_commission_rates WHERE id = %s", (category_id,))
                conn.commit()
                if cursor.rowcount == 0:
                    return ({"status": "error", "message": "分类不存在"}), 404
                return ({"status": "success", "message": "删除成功"})
        finally:
            conn.close()
    except Exception as e:
        print(f"[Products] 删除分类异常: {e}")
        return ({"status": "error", "message": str(e)}), 500
