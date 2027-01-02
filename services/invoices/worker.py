"""独立发票文件消费者。"""
import os
import threading
import time
from datetime import datetime, timedelta
from services.inbound.shipping import VALID, shipments_for_plan as _get_shipments_by_inbound_plan
from services.invoices.export import DeclarationError, _fetch_shipment_invoice_data, _build_excel
from services.invoices.repository import INVOICE_TASK_DIR, _update_invoice_task, _pick_pending_invoice_task, _reset_running_invoice_tasks


def _execute_invoice_task(task_id, shop_id, inbound_plan_id, provider_id, customs_choice=None):
    """
    执行发票整理任务

    简介: 遍历入库计划下的所有货件，逐个生成 xlsx 并打包为 zip。

    详细:
      1. 标记任务为 running，进度 0
      2. 查询入库计划下所有货件
      3. 逐货件调用 _fetch_shipment_invoice_data + _build_excel
      4. 每个 xlsx 写入临时目录
      5. 全部完成后打包为 zip，标记 completed
      6. 异常时标记 failed 并记录错误信息
    """
    try:
        _update_invoice_task(task_id, status='running', progress=0)

        shipments = _get_shipments_by_inbound_plan(shop_id, inbound_plan_id)
        if not shipments:
            _update_invoice_task(task_id, status='failed', message='该入库计划下没有货件')
            return

        total = len(shipments)
        task_dir = os.path.join(INVOICE_TASK_DIR, task_id)
        os.makedirs(task_dir, exist_ok=True)
        zip_path = os.path.join(task_dir, f"{inbound_plan_id}_invoices.zip")

        import zipfile
        xlsx_files = []
        batch_versions = {}

        for idx, shipment in enumerate(shipments):
            shipment_id = shipment['shipment_confirmation_id']
            try:
                _, data = _fetch_shipment_invoice_data(
                    shop_id=shop_id, shipment_id=shipment_id, customs_choice=customs_choice,
                    batch_versions=batch_versions)
                if not data:
                    raise DeclarationError("部分货件缺少装箱明细，请核对后重新导出")

                xlsx_io = _build_excel(data, provider_id=provider_id)
                xlsx_path = os.path.join(task_dir, f"{shipment_id}.xlsx")
                with open(xlsx_path, 'wb') as f:
                    f.write(xlsx_io.getvalue())
                xlsx_files.append(xlsx_path)

                progress = int((idx + 1) / total * 100)
                _update_invoice_task(task_id, progress=progress,
                                     message=f'已处理 {idx + 1}/{total} 个货件')
            except DeclarationError as exc:
                _update_invoice_task(task_id, status='failed', message=str(exc)[:500])
                return

        if not xlsx_files:
            _update_invoice_task(task_id, status='failed', message='没有可导出的数据')
            return

        with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zf:
            for xlsx_path in xlsx_files:
                zf.write(xlsx_path, os.path.basename(xlsx_path))

        _update_invoice_task(task_id, status='completed', progress=100,
                             result_path=zip_path, completed_at=datetime.now(),
                             message=f'共导出 {len(xlsx_files)} 个货件发票')
        print(f"[Invoice Worker] 任务 {task_id} 完成: {zip_path}")

    except Exception as e:
        print(f"[Invoice Worker] 发票导出异常 {type(e).__name__}")
        _update_invoice_task(task_id, status='failed', message='发票生成失败，未发布不完整压缩包')


def _invoice_worker_loop(stop_event=None):
    """
    Worker 主循环

    简介: 死循环轮询 pending 任务，拾取后调用 _execute_invoice_task 执行。

    详细:
      - 有任务时执行，无任务时 sleep 3 秒
      - 执行异常仅标记失败，不影响循环继续
    """
    print("[Invoice Worker] 工作线程已启动")
    while not (stop_event and stop_event.is_set()):
        try:
            task = _pick_pending_invoice_task()
            if task:
                print(f"[Invoice Worker] 开始执行任务: {task['id']}")
                try:
                    _execute_invoice_task(task['id'], task['shop_id'], task['inbound_plan_id'], task['provider_id'],task.get('customs_choice'))
                except Exception as e:
                    print(f"[Invoice Worker] 任务执行异常 {type(e).__name__}")
                    _update_invoice_task(task['id'], status='failed', message='发票任务异常，请核对后重新生成')
            else:
                if stop_event:
                    stop_event.wait(3)
                else:
                    time.sleep(3)
        except Exception as e:
            print(f"[Invoice Worker] 轮询异常: {type(e).__name__}")
            if stop_event:
                stop_event.wait(5)
            else:
                time.sleep(5)
    print("[Invoice Worker] 工作线程已停止")


def _start_invoice_workers(stop_event=None, daemon=True, reset_running=True):
    """
    启动后台 Worker 线程

    简介: 由 app.py 在应用启动时调用，重置遗留任务并启动守护线程。

    详细:
      - reset_running=True 时先恢复上次中断的 running 任务
      - daemon 参数控制线程是否随主进程自动终止
    """
    if reset_running:
        _reset_running_invoice_tasks()
    t = threading.Thread(
        target=_invoice_worker_loop,
        args=(stop_event,),
        name='invoice-worker',
        daemon=daemon,
    )
    t.start()
    print("[Invoice Worker] 后台工作线程已启动")
    return t
