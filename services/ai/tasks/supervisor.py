"""隔离单个任务异常。进程锁或心跳丢失仍由主进程安全退出。"""
from services.ai import database
import logging
from services.incident_center import report
from services.incident_center.business import ai_failure
from services.ai.tasks import chat_tasks, task_runner
from services.ai.workspace import run_ledger
from services.ai.memory import worker as memory_worker

log=logging.getLogger(__name__)


def run(task,stopping,*,handlers):
    try:
        task_runner.process(task,stopping=stopping,handlers=handlers)
    except Exception as exc:
        log.error('AI 任务 %s 未处理异常 %s，停止本次任务',task['id'],type(exc).__name__)
        # 无法确定外部是否已执行，绝不重放。只更新仍由本次租约持有的任务。
        with database.transaction(True) as cur:
            cur.execute("""UPDATE ai_tasks SET status='unknown',phase='unknown',
                error_code='worker_failure',message='任务中断，请核对原请求及实际执行情况',
                completed_at=UTC_TIMESTAMP(3),lease_until=NULL WHERE id=%s AND owner_token=%s AND status='running'""",
                (task['id'],task['owner_token']))
            if not cur.rowcount:return
            cur.execute("""UPDATE ai_plans SET status='unknown',error_code='worker_failure',
                message='任务意外中断，请核对原记录',completed_at=UTC_TIMESTAMP(3)
                WHERE task_id=%s AND status='generating'""",(task['id'],))
            run_ledger.failed(cur,task,'任务中断，请核对原请求')
        ai_failure(task, 'unknown', error=exc)


def collect(future,slot):
    try:
        future.result()
    except Exception as exc:
        # 存储异常时不能猜测写入结果；停止续租，由既有凭据检查接管。
        log.error('AI 工作线程 %s 异常 %s，已隔离',slot,type(exc).__name__)
        report('ai','thread_failure','AI 工作线程异常',error=exc,level='critical')


def summarize(job,stopping):
    memory_worker.process(job,stopping)
