"""任务写入和付费调用共用的租约复核。"""
from services.ai import database
from core.validation import DomainError


def fence(cur,task_id,owner,allow_stop=False):
    """每次调用/落库前核对租约和代次，迟到消费者不能覆盖新结果。"""
    cur.execute('SELECT id,conversation_id,status,owner_token,stop_requested,lease_until>UTC_TIMESTAMP(3) lease_valid FROM ai_tasks WHERE id=%s FOR UPDATE',(task_id,))
    row=cur.fetchone()
    if not row or row['status']!='running' or row['owner_token']!=owner or not row['lease_valid']:raise DomainError('任务租约失效，已停止后续步骤；请核对原调用记录',409)
    if row['stop_requested'] and not allow_stop:raise DomainError('用户请求停止后续分析；已发生调用仍可能计费',409)
    return row


def require_running(task,stopping):
    """在收费和真实执行前核对当前租约与消费者退出信号。"""
    with database.transaction(True) as cur:
        fence(cur,task['id'],task['owner_token'])
    if stopping and stopping():raise DomainError('消费者正在停止，未启动后续操作',409)
