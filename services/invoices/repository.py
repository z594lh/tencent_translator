"""发票任务状态、领取和清理。"""
import os
import shutil
import uuid
from datetime import datetime, timedelta
from core.database import get_db_connection
from services.incident_center import report
from services.shops.customs import validate_choice


INVOICE_TASK_DIR = os.path.join('static', 'shipping_invoice_templates', 'task')


def _create_invoice_task(task_id, shop_id, inbound_plan_id, provider_id, customs_choice=None):
    """
    创建发票整理任务记录

    简介: 向 fba_invoice_tasks 表插入一条 pending 状态的任务。

    详细:
      - 任务有效期 24 小时（expired_at = now + 24h）
      - 初始状态 pending，进度 0
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            validate_choice(cursor,shop_id,customs_choice)
            expired_at = datetime.now() + timedelta(hours=24)
            cursor.execute(
                """INSERT INTO fba_invoice_tasks (id, shop_id, inbound_plan_id, provider_id, customs_choice, status, progress, expired_at)
                   VALUES (%s, %s, %s, %s, %s, 'pending', 0, %s)""",
                (task_id, shop_id, inbound_plan_id, provider_id, customs_choice or None, expired_at)
            )
            conn.commit()
    finally:
        conn.close()


def _update_invoice_task(task_id, status=None, progress=None, message=None, result_path=None, completed_at=None):
    """
    更新发票整理任务状态

    简介: 根据传入的非 None 参数动态构建 UPDATE 语句，更新指定的任务字段。

    详细:
      - 所有参数均为可选，仅更新传入的非 None 字段
      - 常用于进度上报、状态变更、结果路径记录等场景
    """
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
            cursor.execute(
                f"UPDATE fba_invoice_tasks SET {', '.join(fields)} WHERE id = %s",
                tuple(values + [task_id])
            )
            conn.commit()
            account = None
            if status == 'failed':
                try:
                    cursor.execute("""SELECT t.shop_id,s.marketplace_id,s.seller_id FROM fba_invoice_tasks t
                        LEFT JOIN amazon_shops s ON s.id=t.shop_id WHERE t.id=%s""",(task_id,))
                    account = cursor.fetchone()
                except Exception:
                    # 诊断失败不得改变已提交的任务状态，降级为仅管理员可见。
                    account = None
    finally:
        conn.close()
    if status == 'failed':
        account = account or dict(shop_id=0,marketplace_id='',seller_id='')
        report('files','invoice_failed','发票导出失败',job_id=task_id,ref=task_id,
               shop_id=account['shop_id'],market=account['marketplace_id'],scope=account['seller_id'])


def _get_invoice_task(task_id):
    """
    根据 ID 查询单个发票整理任务

    返回:
        dict 或 None（不存在时）
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """SELECT id, shop_id, inbound_plan_id, provider_id, status, progress, message, result_path,
                          created_at, completed_at, expired_at
                   FROM fba_invoice_tasks WHERE id = %s""",
                (task_id,)
            )
            return cursor.fetchone()
    finally:
        conn.close()


def _list_invoice_tasks(shop_id, status=None, page=1, page_size=10):
    """
    分页查询发票整理任务列表

    简介: 按 shop_id 查询，支持 status 过滤和分页。

    返回:
        { list: [dict], total: int, page: int, page_size: int }
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            conditions = ["shop_id = %s"]
            params = [shop_id]
            if status:
                conditions.append("status = %s")
                params.append(status)
            where_clause = " AND ".join(conditions)

            cursor.execute(
                f"SELECT COUNT(*) as total FROM fba_invoice_tasks WHERE {where_clause}",
                tuple(params)
            )
            total = cursor.fetchone()['total']

            offset = (page - 1) * page_size
            cursor.execute(
                f"""SELECT id, shop_id, inbound_plan_id, provider_id, status, progress, message, result_path,
                           created_at, completed_at, expired_at
                    FROM fba_invoice_tasks
                    WHERE {where_clause}
                    ORDER BY created_at DESC
                    LIMIT %s OFFSET %s""",
                tuple(params + [page_size, offset])
            )
            return {"list": cursor.fetchall(), "total": total, "page": page, "page_size": page_size}
    finally:
        conn.close()


def _delete_invoice_task_db(task_id):
    """
    删除任务及关联文件

    简介: 先删除任务对应的临时文件目录，再删除数据库记录。

    详细:
      - 任务目录: static/shipping_invoice_templates/task/<task_id>/
      - 使用 shutil.rmtree 递归删除

    返回:
        bool: True 表示成功删除，False 表示任务不存在
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT result_path FROM fba_invoice_tasks WHERE id = %s", (task_id,))
            row = cursor.fetchone()
            if row:
                task_dir = os.path.join(INVOICE_TASK_DIR, task_id)
                if os.path.exists(task_dir):
                    shutil.rmtree(task_dir, ignore_errors=True)
                cursor.execute("DELETE FROM fba_invoice_tasks WHERE id = %s", (task_id,))
                conn.commit()
                return True
            return False
    finally:
        conn.close()


def _cancel_invoice_task_db(task_id):
    """
    取消 pending 状态的任务

    简介: 仅允许取消尚未开始执行的任务。

    返回:
        (bool, str): (是否成功, 错误消息或 None)
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT status FROM fba_invoice_tasks WHERE id = %s", (task_id,))
            row = cursor.fetchone()
            if not row:
                return False, "任务不存在"
            if row['status'] != 'pending':
                return False, "只能取消 pending 状态的任务"
            cursor.execute("UPDATE fba_invoice_tasks SET status = 'cancelled' WHERE id = %s", (task_id,))
            conn.commit()
            return True, None
    finally:
        conn.close()


def _retry_invoice_task_db(task_id):
    """
    重试失败或已取消的任务

    简介: 基于原任务参数创建新任务并提交，返回新任务 ID。

    详细:
      - 仅 failed 或 cancelled 状态可重试
      - 会先清理过期任务
      - 新任务 ID 为新的 UUID

    返回:
        (bool, str): (是否成功, 错误消息 或 新 task_id)
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT status FROM fba_invoice_tasks WHERE id = %s", (task_id,))
            row = cursor.fetchone()
            if not row:
                return False, "任务不存在"
            if row['status'] not in ('failed', 'cancelled'):
                return False, "只能重试 failed 或 cancelled 状态的任务"

            cursor.execute(
                """SELECT shop_id, inbound_plan_id, provider_id,customs_choice FROM fba_invoice_tasks WHERE id = %s""",
                (task_id,)
            )
            orig = cursor.fetchone()
            new_task_id = str(uuid.uuid4())
            _cleanup_old_invoice_tasks()
            _create_invoice_task(new_task_id, orig['shop_id'], orig['inbound_plan_id'], orig['provider_id'],orig['customs_choice'])
            conn.commit()
            return True, new_task_id
    finally:
        conn.close()


def _pick_pending_invoice_task():
    """
    取出一条 pending 任务并标记为 running

    简介: 按创建时间升序取最早的一条 pending 任务，原子性标记为 running。

    详细:
      - 使用 SELECT + UPDATE 实现简单的任务分发
      - 返回的任务信息供 Worker 执行使用

    返回:
        dict 或 None（无待处理任务时）
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """SELECT id, shop_id, inbound_plan_id, provider_id, customs_choice, status, progress, message, result_path,
                          created_at, completed_at, expired_at
                   FROM fba_invoice_tasks
                   WHERE status = 'pending'
                   ORDER BY created_at ASC
                   LIMIT 1
                   FOR UPDATE"""
            )
            row = cursor.fetchone()
            if row:
                cursor.execute(
                    "UPDATE fba_invoice_tasks SET status = 'running' WHERE id = %s AND status = 'pending'",
                    (row['id'],),
                )
                if cursor.rowcount != 1:
                    conn.rollback()
                    return None
                conn.commit()
            else:
                conn.rollback()
            return row
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _reset_running_invoice_tasks():
    """
    重置遗留的 running 任务为 pending

    简介: Worker 启动时调用，将上次异常中断的 running 任务恢复为 pending 重新执行。
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("UPDATE fba_invoice_tasks SET status = 'pending' WHERE status = 'running'")
            affected = cursor.rowcount
            conn.commit()
            if affected:
                print(f"[Invoice Worker] 已重置 {affected} 个 running 任务为 pending")
    finally:
        conn.close()


def _cleanup_old_invoice_tasks():
    """
    清理过期或超时的旧任务

    简介: 删除已过期或超过 24 小时的已完成/失败任务及其临时文件。

    详细:
      - 清理条件: expired_at < NOW() 或 (created_at < 24h前 且状态为 completed/failed)
      - 同时删除对应磁盘上的 task 目录
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """SELECT id, result_path FROM fba_invoice_tasks
                   WHERE expired_at < NOW()
                      OR (created_at < DATE_SUB(NOW(), INTERVAL 24 HOUR)
                          AND status IN ('completed', 'failed'))"""
            )
            old_tasks = cursor.fetchall()
            for t in old_tasks:
                task_dir = os.path.join(INVOICE_TASK_DIR, t['id'])
                if os.path.exists(task_dir):
                    shutil.rmtree(task_dir, ignore_errors=True)
            if old_tasks:
                ids = [t['id'] for t in old_tasks]
                placeholders = ','.join(['%s'] * len(ids))
                cursor.execute(f"DELETE FROM fba_invoice_tasks WHERE id IN ({placeholders})", ids)
                conn.commit()
    finally:
        conn.close()
