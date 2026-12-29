"""收支分类校验及管理。"""
from core.database import get_db_connection


VALID_TRANSACTION_TYPES = {'expense', 'income', 'adjustment'}


# ============================================================
# 分类管理: 列表（可分页）
# ============================================================
def get_categories(query_args):
    """管理页分类列表，支持分页与 type 筛选"""
    try:
        cat_type = query_args.get('type', '').strip()
        page = int(query_args.get('page', 1))
        page_size = int(query_args.get('page_size', 50))

        if page < 1:
            page = 1
        if page_size < 1 or page_size > 200:
            page_size = 50

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                conditions = []
                params = []
                if cat_type:
                    conditions.append("type IN (%s, 'all')")
                    params.append(cat_type)

                where_sql = "WHERE is_active = 1" + (" AND " + " AND ".join(conditions) if conditions else "")
                if cat_type:
                    where_sql = "WHERE " + " AND ".join(conditions) + " AND is_active = 1"

                cursor.execute(f"SELECT COUNT(*) as total FROM transaction_categories {where_sql}", params)
                total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                cursor.execute(f"""
                    SELECT id, code, name, type, color, sort_order, is_active, created_at, updated_at
                    FROM transaction_categories
                    {where_sql}
                    ORDER BY sort_order ASC, id ASC
                    LIMIT %s OFFSET %s
                """, params + [page_size, offset])
                rows = cursor.fetchall()

                return ({
                    "status": "success",
                    "data": {"list": rows, "total": total, "page": page, "page_size": page_size}
                })
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 获取分类列表异常: {e}")
        return ({"status": "error", "message": f"获取失败: {e}"}), 500


# ============================================================
# 分类管理: 详情
# ============================================================
def get_category_detail(id):
    """获取单个交易分类详情"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT id, code, name, type, color, sort_order, is_active, created_at, updated_at
                    FROM transaction_categories WHERE id = %s
                """, (id,))
                row = cursor.fetchone()
                if not row:
                    return ({"status": "error", "message": "分类不存在"}), 404

                return ({"status": "success", "data": row})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 获取分类详情异常: {e}")
        return ({"status": "error", "message": f"获取失败: {e}"}), 500


# ============================================================
# 分类管理: 新增
# ============================================================
def create_category(read_json):
    """新增交易分类"""
    try:
        data = read_json()
        if not data:
            return ({"status": "error", "message": "请求数据不能为空"}), 400

        code = data.get('code', '').strip()
        name = data.get('name', '').strip()
        cat_type = data.get('type', 'expense').strip()
        color = data.get('color', '#95a5a6').strip()
        sort_order = int(data.get('sort_order', 0))

        if not code:
            return ({"status": "error", "message": "编码不能为空"}), 400
        if not name:
            return ({"status": "error", "message": "名称不能为空"}), 400
        if cat_type not in {'expense', 'income', 'adjustment', 'all'}:
            return ({"status": "error", "message": "无效的分类类型"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id FROM transaction_categories WHERE code = %s", (code,))
                if cursor.fetchone():
                    return ({"status": "error", "message": "编码已存在"}), 400

                cursor.execute("""
                    INSERT INTO transaction_categories (code, name, type, color, sort_order)
                    VALUES (%s, %s, %s, %s, %s)
                """, (code, name, cat_type, color, sort_order))
                conn.commit()
                new_id = cursor.lastrowid

                return ({"status": "success", "message": "新增成功", "data": {"id": new_id}}), 201
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 新增分类异常: {e}")
        return ({"status": "error", "message": f"新增失败: {e}"}), 500


# ============================================================
# 分类管理: 编辑
# ============================================================
def update_category(read_json, id):
    """编辑交易分类"""
    try:
        data = read_json()
        if not data:
            return ({"status": "error", "message": "请求数据不能为空"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id FROM transaction_categories WHERE id = %s", (id,))
                if not cursor.fetchone():
                    return ({"status": "error", "message": "分类不存在"}), 404

                update_fields = []
                params = []

                if 'code' in data:
                    new_code = data['code'].strip()
                    cursor.execute("SELECT id FROM transaction_categories WHERE code = %s AND id != %s", (new_code, id))
                    if cursor.fetchone():
                        return ({"status": "error", "message": "编码已存在"}), 400
                    update_fields.append("code = %s")
                    params.append(new_code)
                if 'name' in data:
                    update_fields.append("name = %s")
                    params.append(data['name'].strip())
                if 'type' in data:
                    new_type = data['type'].strip()
                    if new_type not in {'expense', 'income', 'adjustment', 'all'}:
                        return ({"status": "error", "message": "无效的分类类型"}), 400
                    update_fields.append("type = %s")
                    params.append(new_type)
                if 'color' in data:
                    update_fields.append("color = %s")
                    params.append(data['color'].strip())
                if 'sort_order' in data:
                    update_fields.append("sort_order = %s")
                    params.append(int(data['sort_order']))
                if 'is_active' in data:
                    update_fields.append("is_active = %s")
                    params.append(1 if data['is_active'] else 0)

                if not update_fields:
                    return ({"status": "error", "message": "没有需要更新的字段"}), 400

                params.append(id)
                sql = f"UPDATE transaction_categories SET {', '.join(update_fields)} WHERE id = %s"
                cursor.execute(sql, tuple(params))
                conn.commit()

                return ({"status": "success", "message": "更新成功"})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 更新分类异常: {e}")
        return ({"status": "error", "message": f"更新失败: {e}"}), 500


# ============================================================
# 分类管理: 删除（仅允许未关联数据时）
# ============================================================
def delete_category(id):
    """删除交易分类（仅允许未被 transactions 引用的分类）"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT code FROM transaction_categories WHERE id = %s", (id,))
                row = cursor.fetchone()
                if not row:
                    return ({"status": "error", "message": "分类不存在"}), 404

                cursor.execute("SELECT COUNT(*) as cnt FROM transactions WHERE category = %s", (row['code'],))
                usage = cursor.fetchone()
                if usage['cnt'] > 0:
                    return ({"status": "error", "message": f"该分类已被 {usage['cnt']} 条交易记录引用，无法删除"}), 400

                cursor.execute("DELETE FROM transaction_categories WHERE id = %s", (id,))
                conn.commit()

                return ({"status": "success", "message": "删除成功"})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Transactions] 删除分类异常: {e}")
        return ({"status": "error", "message": f"删除失败: {e}"}), 500
