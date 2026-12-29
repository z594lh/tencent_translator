"""箱唛任务持久化、领取和文件清理。"""
import os
import json
import uuid
import shutil
from datetime import datetime, timedelta
from core.database import get_db_connection
from services.incident_center import report


# 箱唛整理任务输出目录配置
FBA_LABEL_TASK_DIR = os.path.join('static', 'fba_labels', 'task')


def _create_task(task_id, shop_id, inbound_plan_id, crop_config=None, cargo_agent_path=None, logistics_provider_id=1):
    """创建任务记录"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            expired_at = datetime.now() + timedelta(hours=24)
            crop_config_json = json.dumps(crop_config) if crop_config else None
            sql = """
                INSERT INTO fba_label_tasks (id, shop_id, inbound_plan_id, crop_config, cargo_agent_path, logistics_provider_id, status, progress, expired_at)
                VALUES (%s, %s, %s, %s, %s, %s, 'pending', 0, %s)
            """
            cursor.execute(sql, (task_id, shop_id, inbound_plan_id, crop_config_json, cargo_agent_path, logistics_provider_id, expired_at))
            conn.commit()
    finally:
        conn.close()


def _update_task(task_id, status=None, progress=None, message=None, result_path=None, completed_at=None):
    """更新任务状态"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            fields = []
            values = []
            if status is not None:
                fields.append("status = %s")
                values.append(status)
            if progress is not None:
                fields.append("progress = %s")
                values.append(progress)
            if message is not None:
                fields.append("message = %s")
                values.append(message)
            if result_path is not None:
                fields.append("result_path = %s")
                values.append(result_path)
            if completed_at is not None:
                fields.append("completed_at = %s")
                values.append(completed_at)
            if not fields:
                return
            sql = f"UPDATE fba_label_tasks SET {', '.join(fields)} WHERE id = %s"
            cursor.execute(sql, tuple(values + [task_id]))
            conn.commit()
    finally:
        conn.close()
    if status == 'failed':
        report('files','label_failed','箱唛任务失败',job_id=task_id)


def _get_task(task_id):
    """查询任务"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT id, shop_id, inbound_plan_id, crop_config, cargo_agent_path, logistics_provider_id,
                       status, progress, message, result_path,
                       created_at, completed_at, expired_at
                FROM fba_label_tasks WHERE id = %s
            """, (task_id,))
            row = cursor.fetchone()
            if row and row.get('crop_config'):
                try:
                    row['crop_config'] = json.loads(row['crop_config'])
                except Exception:
                    row['crop_config'] = None
            return row
    finally:
        conn.close()


def _cleanup_old_tasks():
    """清理过期任务（24小时前）"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT id, result_path, cargo_agent_path FROM fba_label_tasks
                WHERE expired_at < NOW()
                   OR (created_at < DATE_SUB(NOW(), INTERVAL 24 HOUR)
                       AND status IN ('completed', 'failed'))
            """)
            rows = cursor.fetchall()
            for row in rows:
                task_id = row['id']
                # 清理结果目录
                task_dir = os.path.join(FBA_LABEL_TASK_DIR, task_id)
                if os.path.exists(task_dir):
                    shutil.rmtree(task_dir, ignore_errors=True)
                # 清理货代文件
                if row.get('cargo_agent_path') and os.path.exists(row['cargo_agent_path']):
                    agent_dir = os.path.dirname(row['cargo_agent_path'])
                    if os.path.exists(agent_dir):
                        shutil.rmtree(agent_dir, ignore_errors=True)
                cursor.execute("DELETE FROM fba_label_tasks WHERE id = %s", (task_id,))
            conn.commit()
    finally:
        conn.close()


def _pick_pending_task():
    """在事务中取出一个 pending 任务并锁定为 running。

    ``FOR UPDATE`` 保证多个消费者并发轮询时，同一任务不会被重复领取。
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT id, shop_id, inbound_plan_id, crop_config, logistics_provider_id, status, progress, message, result_path,
                       created_at, completed_at, expired_at
                FROM fba_label_tasks
                WHERE status = 'pending'
                ORDER BY created_at ASC
                LIMIT 1
                FOR UPDATE
            """)
            row = cursor.fetchone()
            if row:
                cursor.execute(
                    "UPDATE fba_label_tasks SET status = 'running' WHERE id = %s AND status = 'pending'",
                    (row['id'],),
                )
                if cursor.rowcount != 1:
                    conn.rollback()
                    return None
                conn.commit()
                if row.get('crop_config'):
                    try:
                        row['crop_config'] = json.loads(row['crop_config'])
                    except Exception:
                        row['crop_config'] = None
            else:
                conn.rollback()
            return row
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _reset_running_tasks():
    """服务启动时，把 running 状态的任务重置为 pending"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("UPDATE fba_label_tasks SET status = 'pending' WHERE status = 'running'")
            affected = cursor.rowcount
            conn.commit()
            if affected:
                print(f"[Label Worker] 已重置 {affected} 个 running 任务为 pending")
    finally:
        conn.close()


def _list_tasks(shop_id, status=None, page=1, page_size=10):
    """分页查询任务列表（连表货代信息）"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            conditions = ["t.shop_id = %s"]
            params = [shop_id]
            if status:
                conditions.append("t.status = %s")
                params.append(status)
            where_clause = " AND ".join(conditions)

            cursor.execute(
                f"SELECT COUNT(*) as total FROM fba_label_tasks t WHERE {where_clause}",
                tuple(params)
            )
            total = cursor.fetchone()['total']

            offset = (page - 1) * page_size
            cursor.execute(f"""
                SELECT
                    t.id, t.shop_id, t.inbound_plan_id, t.status, t.progress, t.message, t.result_path,
                    t.logistics_provider_id,
                    t.created_at, t.completed_at, t.expired_at,
                    p.name as logistics_name
                FROM fba_label_tasks t
                LEFT JOIN logistics_providers p ON t.logistics_provider_id = p.id
                WHERE {where_clause}
                ORDER BY t.created_at DESC
                LIMIT %s OFFSET %s
            """, tuple(params + [page_size, offset]))
            rows = cursor.fetchall()
            return {
                "list": rows,
                "total": total,
                "page": page,
                "page_size": page_size
            }
    finally:
        conn.close()


def _delete_task_db(task_id):
    """删除任务记录及文件"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT result_path, cargo_agent_path FROM fba_label_tasks WHERE id = %s", (task_id,))
            row = cursor.fetchone()
            if row:
                # 清理结果目录
                task_dir = os.path.join(FBA_LABEL_TASK_DIR, task_id)
                if os.path.exists(task_dir):
                    shutil.rmtree(task_dir, ignore_errors=True)
                # 清理货代文件
                if row.get('cargo_agent_path') and os.path.exists(row['cargo_agent_path']):
                    agent_dir = os.path.dirname(row['cargo_agent_path'])
                    if os.path.exists(agent_dir):
                        shutil.rmtree(agent_dir, ignore_errors=True)
                cursor.execute("DELETE FROM fba_label_tasks WHERE id = %s", (task_id,))
                conn.commit()
                return True
            return False
    finally:
        conn.close()


def _cancel_task_db(task_id):
    """取消 pending 状态的任务"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT status FROM fba_label_tasks WHERE id = %s", (task_id,))
            row = cursor.fetchone()
            if not row:
                return False, "任务不存在"
            if row['status'] != 'pending':
                return False, "只能取消 pending 状态的任务"
            cursor.execute("UPDATE fba_label_tasks SET status = 'cancelled' WHERE id = %s", (task_id,))
            conn.commit()
            return True, None
    finally:
        conn.close()


def _retry_task_db(task_id):
    """复制失败任务为新任务（含货代信息）"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT shop_id, inbound_plan_id, crop_config, cargo_agent_path, logistics_provider_id
                FROM fba_label_tasks WHERE id = %s
            """, (task_id,))
            row = cursor.fetchone()
            if not row:
                return None, "任务不存在"

            new_task_id = str(uuid.uuid4())
            expired_at = datetime.now() + timedelta(hours=24)
            cursor.execute("""
                INSERT INTO fba_label_tasks (id, shop_id, inbound_plan_id, crop_config, cargo_agent_path, logistics_provider_id, status, progress, expired_at)
                VALUES (%s, %s, %s, %s, %s, %s, 'pending', 0, %s)
            """, (new_task_id, row['shop_id'], row['inbound_plan_id'], row.get('crop_config'),
                  row.get('cargo_agent_path'), row.get('logistics_provider_id', 0), expired_at))
            conn.commit()
            return new_task_id, None
    finally:
        conn.close()
