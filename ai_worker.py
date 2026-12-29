"""AI续聊消费者的根目录独立入口。

与worker.py（箱唛/发票）、cron_worker.py（计划任务）分别运行；
不得从Gunicorn/Web import启动。只读预检使用python ai_worker.py --check。
"""
from services.ai import database
from services.incident_center import report as report_incident
import argparse
import signal
import threading
import uuid
from pymysql.err import OperationalError, InterfaceError
from concurrent.futures import ThreadPoolExecutor
from services.ai.tasks import chat_tasks
from services.ai import tools
from services.ai.tasks import supervisor
from services.ai.conversations import runner as chat_runner
from services.ai_operations import daily_queue
from services.ai.plans import confirmation_runner
from functools import partial
from services.ai.memory import queue as memory_queue

LOCK_NAME='ai_operations_shared_chat_worker'


def handlers():
    """在进程入口装配三个处理器，只有对话需要读取附件。"""
    from services.ai_chat import images
    return {'chat':partial(chat_runner.process,expand_images=images.expand),
            'daily':daily_queue.consume,'execute':confirmation_runner.consume}


def check():
    """只读部署预检；不发心跳、不领取任务、不调用AI或Amazon。"""
    with database.transaction() as cur:
        chat_tasks.schema(cur);tools.check_schema(cur)
    from services.ai.providers import registry
    scenes=registry.readiness()
    return {'status':'ready' if all(v=='ready' for v in scenes.values()) else 'degraded',
            'worker':chat_tasks.health(),'scenes':scenes,'note':'只读检查结构和本地凭证配置，未验证外部授权与额度'}


def poll(personal,shutdown):
    """仅重试领取动作。提交结果不确定的旧租约由过期检查处理，不重放任何业务。"""
    for delay in (1,2,4,None):
        if shutdown.is_set():return None
        try:
            return chat_tasks.claim(personal=personal)
        except (OperationalError,InterfaceError) as exc:
            if delay is None or (isinstance(exc,OperationalError) and
                    (not exc.args or exc.args[0] not in (1040,1205,1213,2003,2006,2013))):
                raise
            print('AI 队列暂时不可用，稍后重新领取',type(exc).__name__,delay,flush=True)
            shutdown.wait(delay)


def serve():
    """持有跨进程锁单实例消费，心跳线程仅属于独立进程，长模型调用期间持续续租。"""
    lock_connection=database.get_db_connection();acquired=False
    shutdown=threading.Event();heartbeat_stop=threading.Event();failed=threading.Event();state_lock=threading.Lock()
    state={};instance=uuid.uuid4().hex;thread=None
    def request_stop(_signum,_frame):
        """停止领取新任务和后续模型轮次，等待已发请求落库；心跳持续到当前处理结束。"""
        shutdown.set()
    def heartbeat():
        """同一线程检查进程锁连接并续心跳/任务租约，丢锁不自动重连。"""
        while not heartbeat_stop.wait(15):
            try:
                lock_connection.ping(reconnect=False)
                with database.transaction(True) as cur:
                    cur.execute("UPDATE ai_worker_state SET heartbeat_at=UTC_TIMESTAMP(3) WHERE worker_key='shared_chat' AND owner_token=%s",(instance,))
                    if not cur.rowcount:raise RuntimeError('worker instance changed')
                    with state_lock:tasks=list(state.values())
                    for task in tasks:
                        cur.execute("UPDATE ai_tasks SET heartbeat_at=UTC_TIMESTAMP(3),lease_until=DATE_ADD(UTC_TIMESTAMP(3),INTERVAL 90 SECOND) WHERE id=%s AND status='running' AND owner_token=%s",(task['id'],task['owner_token']))
            except Exception as exc:
                report_incident('worker','ai_heartbeat','AI 消费者心跳或锁异常',level='critical',error=exc)
                failed.set()
                shutdown.set()
                print('AI消费者心跳或进程锁异常，停止后续请求；请核对原任务，不自动重复收费',flush=True)
                return
    try:
        report=check()
        for scene,status in report['scenes'].items():
            if status!='ready':print('模型场景不可用',scene,status,flush=True)
        with lock_connection.cursor() as cur:
            cur.execute('SELECT GET_LOCK(%s,0) acquired',(LOCK_NAME,));acquired=cur.fetchone()['acquired']==1
        lock_connection.rollback()
        if not acquired:
            print('已有AI会话消费者，当前实例退出',flush=True);return 1
        with database.transaction(True) as cur:
            cur.execute("""INSERT INTO ai_worker_state(worker_key,owner_token,started_at,heartbeat_at)
                VALUES ('shared_chat',%s,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))
                ON DUPLICATE KEY UPDATE owner_token=VALUES(owner_token),state='running',started_at=VALUES(started_at),heartbeat_at=VALUES(heartbeat_at)""",(instance,))
            # 独立业务请求由 Web 或同步进程持有，重启聊天消费者不能判定其已中断。
            cur.execute("UPDATE ai_model_requests SET status='unknown' WHERE status='pending' AND conversation_id IS NOT NULL")
        memory_queue.recover()
        for name in (signal.SIGTERM,signal.SIGINT):signal.signal(name,request_stop)
        thread=threading.Thread(target=heartbeat,name='ai-chat-heartbeat',daemon=True);thread.start()
        print('AI统一消费者已启动：人工分析、每日优化及显式确认执行；人工建议不自动提交',flush=True)
        from services.ai_chat import images
        routes=handlers()
        import time
        last_cleanup=0
        # 给每日托管和确认执行保留独立名额，两个私人会话可同时处理。
        with ThreadPoolExecutor(max_workers=4,thread_name_prefix='ai-job') as pool:
            running={}
            summary=None
            next_memory_check=0
            while not shutdown.is_set():
                # 空闲时也回收另一个名额已结束的任务，避免持续续租。
                for slot,future in list(running.items()):
                    if future.done():
                        with state_lock:state.pop(slot,None)
                        supervisor.collect(running.pop(slot),slot)
                for slot in (0,1,2):
                    if slot in running:continue
                    try:
                        task=poll(slot!=0,shutdown=shutdown)
                    except Exception as exc:
                        report_incident('worker','ai_claim','AI 队列领取失败',level='critical',error=exc)
                        print('AI 队列领取异常，停止新请求并等待进程恢复',type(exc).__name__,flush=True)
                        failed.set()
                        shutdown.set()
                        break
                    if not task:
                        if slot==1:break
                        continue
                    with state_lock:state[slot]=task
                    running[slot]=pool.submit(supervisor.run,task,shutdown.is_set,handlers=routes)
                if shutdown.is_set():break
                # 摘要不占聊天或每日名额。只有一个摘要线程，启动时按进程锁恢复。
                if summary is not None and summary.done():
                    supervisor.collect(summary,'memory')
                    summary=None
                if summary is None and time.monotonic()>=next_memory_check:
                    next_memory_check=time.monotonic()+5
                    try:
                        job=memory_queue.claim()
                        if job:summary=pool.submit(supervisor.summarize,job,shutdown.is_set)
                    except Exception as exc:
                        report_incident('worker','memory_claim','摘要队列领取失败',error=exc)
                        print('摘要队列检查失败',type(exc).__name__,flush=True)
                if time.monotonic()-last_cleanup>3600:
                    last_cleanup=time.monotonic()
                    try:images.cleanup()
                    except Exception:print('助手临时图片清理失败，稍后重试',flush=True)
                shutdown.wait(1)
        return 1 if failed.is_set() else 0
    finally:
        heartbeat_stop.set()
        if thread:thread.join(timeout=30)
        if acquired:
            try:
                with database.transaction(True) as cur:
                    cur.execute("UPDATE ai_worker_state SET state='stopped' WHERE worker_key='shared_chat' AND owner_token=%s",(instance,))
                with lock_connection.cursor() as cur:cur.execute('SELECT RELEASE_LOCK(%s)',(LOCK_NAME,))
            except Exception:pass
        lock_connection.close()


def main():
    """显式命令行入口，默认启动消费者；开发只能使用--check或隔离模型检查。"""
    parser=argparse.ArgumentParser(description='AI共享对话独立消费者')
    parser.add_argument('--check',action='store_true',help='只读结构与心跳预检，不消费任务')
    args=parser.parse_args()
    if args.check:
        from services.ai.core.codec import dumps
        report=check()
        print(dumps(report),flush=True);return 0 if report['status']=='ready' else 1
    try:return serve()
    except Exception as exc:
        report_incident('worker','ai_start','AI 消费者启动或存储失败',level='critical',error=exc)
        print('AI消费者启动或存储异常，请核对迁移与服务日志；不会自动重放已登记模型请求',flush=True)
        return 1


if __name__=='__main__':raise SystemExit(main())
