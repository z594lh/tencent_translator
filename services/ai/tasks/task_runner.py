"""共享队列只分发已登记任务，按租约隔离异常。"""
from services.ai import database
from services.listing_performance.common import DomainError
from services.ai.tasks import chat_tasks
from services.ai.tasks.schedule import LockBusy
from services.ai.conversations.protocol import native_task, LEGACY_MESSAGE


def process(task,*,handlers,stopping=None):
    """业务处理器由消费者入口装配，不能用任务参数指定代码路径。"""
    with database.transaction() as cur:current_protocol=native_task(cur,task)
    if not current_protocol:
        chat_tasks.fail(task,'legacy_protocol',LEGACY_MESSAGE)
        return
    try:
        handler=handlers.get(task['task_type'])
        if not handler:raise DomainError('任务类型无效',422)
        handler(task,stopping=stopping)
    except LockBusy:
        # 仅在取得业务锁前退避，提示词文本和上游错误不能触发重排。
        try:chat_tasks.requeue(task)
        except DomainError as error:chat_tasks.fail(task,'stopped',str(error))
    except DomainError as error:
        chat_tasks.fail(task,'stopped',str(error))
    except Exception:
        chat_tasks.fail(task,'unknown','作业未正常结束；仅核对原分析和执行记录，不自动重放')
