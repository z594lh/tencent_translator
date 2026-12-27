"""队列与托管共用同一事务的账本联动。不可覆盖托管已经登记的结果。"""


def cancelled(cur,task):
    if task.get('run_id') and task.get('task_type')=='daily':
        cur.execute("""UPDATE ai_operation_daily_runs SET status='paused',message='每日任务已在排队阶段取消，未调用AI或修改平台',
            completed_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3)
            WHERE id=%s AND managed_id=%s AND status='queued'""",(task['run_id'],task['managed_id']))


def failed(cur,task,note):
    """仅在已锁定并终止对应队列任务的事务中调用，保留已经落库的每日结果。"""
    if task.get('run_id') and task.get('task_type')=='daily':
        cur.execute("""UPDATE ai_operation_daily_runs SET status='failed',message=%s,
            completed_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3)
            WHERE id=%s AND managed_id=%s AND completed_at IS NULL
            AND status IN ('queued','running','preparing','analyzing','executing')""",
            (note[:500],task['run_id'],task['managed_id']))
