"""货代信息。"""
from core.database import get_db_connection


def list_providers(query_args):
    """查询货代列表（支持分页、搜索）"""
    try:
        keyword = query_args.get('keyword', '').strip() or None
        status = query_args.get('status', '').strip() or None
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
                    conditions.append("(name LIKE %s OR contact_person LIKE %s OR phone LIKE %s)")
                    like_val = f"%{keyword}%"
                    params.extend([like_val, like_val, like_val])

                if status is not None:
                    conditions.append("status = %s")
                    params.append(int(status))

                where_clause = " AND ".join(conditions)

                cursor.execute(f"SELECT COUNT(*) as total FROM logistics_providers WHERE {where_clause}", tuple(params))
                total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                cursor.execute(f"""
                    SELECT id, name, contact_person, phone, email, address, remark, status, created_at, updated_at
                    FROM logistics_providers
                    WHERE {where_clause}
                    ORDER BY id DESC
                    LIMIT %s OFFSET %s
                """, tuple(params + [page_size, offset]))
                rows = cursor.fetchall()

                return ({
                    "status": "success",
                    "data": {"list": rows, "total": total, "page": page, "page_size": page_size}
                })
        finally:
            conn.close()

    except Exception as e:
        print(f"[Logistics] 查询货代异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def get_provider(provider_id):
    """查询单个货代详情"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT id, name, contact_person, phone, email, address, remark, status, created_at, updated_at
                    FROM logistics_providers WHERE id = %s
                """, (provider_id,))
                row = cursor.fetchone()

                if not row:
                    return ({"status": "error", "message": "货代不存在"}), 404

                return ({"status": "success", "data": row})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Logistics] 查询货代详情异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def create_provider(read_json):
    """创建货代"""
    try:
        data = read_json() or {}
        name = data.get('name', '').strip()
        if not name:
            return ({"status": "error", "message": "货代名称不能为空"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO logistics_providers (name, contact_person, phone, email, address, remark, status)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                """, (
                    name,
                    data.get('contact_person', '').strip() or None,
                    data.get('phone', '').strip() or None,
                    data.get('email', '').strip() or None,
                    data.get('address', '').strip() or None,
                    data.get('remark', '').strip() or None,
                    data.get('status', 1)
                ))
                conn.commit()
                new_id = cursor.lastrowid

                return ({"status": "success", "message": "创建成功", "data": {"id": new_id}})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Logistics] 创建货代异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def update_provider(read_json, provider_id):
    """更新货代"""
    try:
        data = read_json() or {}
        name = data.get('name', '').strip()
        if not name:
            return ({"status": "error", "message": "货代名称不能为空"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    UPDATE logistics_providers
                    SET name=%s, contact_person=%s, phone=%s, email=%s, address=%s, remark=%s, status=%s
                    WHERE id = %s
                """, (
                    name,
                    data.get('contact_person', '').strip() or None,
                    data.get('phone', '').strip() or None,
                    data.get('email', '').strip() or None,
                    data.get('address', '').strip() or None,
                    data.get('remark', '').strip() or None,
                    data.get('status', 1),
                    provider_id
                ))
                conn.commit()

                if cursor.rowcount == 0:
                    return ({"status": "error", "message": "货代不存在或无需更新"}), 404

                return ({"status": "success", "message": "更新成功"})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Logistics] 更新货代异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def batch_update_provider_status(read_json):
    """批量修改货代状态"""
    try:
        data = read_json() or {}
        ids = data.get('ids', [])
        status = data.get('status')

        if not ids or not isinstance(ids, list):
            return ({"status": "error", "message": "请提供要修改的ID列表"}), 400
        if status is None:
            return ({"status": "error", "message": "请提供目标状态"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                placeholders = ', '.join(['%s'] * len(ids))
                sql = f"UPDATE logistics_providers SET status = %s WHERE id IN ({placeholders})"
                cursor.execute(sql, tuple([int(status)] + [int(i) for i in ids]))
                conn.commit()
                return ({
                    "status": "success",
                    "message": f"成功更新 {cursor.rowcount} 条记录",
                    "data": {"affected": cursor.rowcount}
                })
        finally:
            conn.close()
    except Exception as e:
        print(f"[Logistics] 批量更新货代状态异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def delete_provider(provider_id):
    """删除货代（有关联运单时禁止删除）"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT COUNT(*) as cnt FROM logistics_waybills WHERE provider_id = %s", (provider_id,))
                cnt = cursor.fetchone()['cnt']
                if cnt > 0:
                    return ({"status": "error", "message": f"该货代存在 {cnt} 个运单，无法删除"}), 400

                cursor.execute("DELETE FROM logistics_providers WHERE id = %s", (provider_id,))
                conn.commit()

                if cursor.rowcount == 0:
                    return ({"status": "error", "message": "货代不存在"}), 404

                return ({"status": "success", "message": "删除成功"})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Logistics] 删除货代异常: {e}")
        return ({"status": "error", "message": str(e)}), 500
