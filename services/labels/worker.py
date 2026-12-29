"""独立箱唛任务消费者。"""
import threading
import time
from services.labels.repository import _update_task, _pick_pending_task, _reset_running_tasks
from services.labels.organize import _execute_task


def _label_worker_loop(stop_event=None):
    """后台工作线程主循环：轮询 pending 任务并执行"""
    print("[Label Worker] 工作线程已启动")
    while not (stop_event and stop_event.is_set()):
        try:
            task = _pick_pending_task()
            if task:
                task_id = task['id']
                print(f"[Label Worker] 开始执行任务: {task_id}")
                try:
                    _execute_task(
                        task_id=task_id,
                        shop_id=task['shop_id'],
                        inbound_plan_id=task['inbound_plan_id'],
                        crop_config=task.get('crop_config') or {"x_ratio": [0, 1], "y_ratio": [0, 0.667]},
                        logistics_provider_id=task.get('logistics_provider_id', 0)
                    )
                except Exception as e:
                    print(f"[Label Worker] 任务 {task_id} 执行异常: {e}")
                    import traceback
                    traceback.print_exc()
                    _update_task(task_id, status='failed', message=str(e)[:500])
            else:
                if stop_event:
                    stop_event.wait(3)
                else:
                    time.sleep(3)
        except Exception as e:
            print(f"[Label Worker] 轮询异常: {e}")
            import traceback
            traceback.print_exc()
            if stop_event:
                stop_event.wait(5)
            else:
                time.sleep(5)
    print("[Label Worker] 工作线程已停止")


def _start_label_workers(stop_event=None, daemon=True, reset_running=True):
    """启动后台工作线程（服务初始化时调用）"""
    if reset_running:
        _reset_running_tasks()
    t = threading.Thread(
        target=_label_worker_loop,
        args=(stop_event,),
        name='label-worker',
        daemon=daemon,
    )
    t.start()
    print("[Label Worker] 后台工作线程已启动")
    return t
