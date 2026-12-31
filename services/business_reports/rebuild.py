from core.time import local_timestamp as _now_str
from core.database import get_db_connection
from services.amazon_finance.accounts import accounts
from services.amazon_finance.report_queue import consume
from services.business_reports import calendar, changes
from services.business_reports.daily import generate_queued
from services.business_reports.sku_sales import generate_sku_sales
from services.advertising.reports.daily import generate_advertising_daily


def run():
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("SELECT id, report_date, task_type FROM report_rebuild_tasks WHERE status = 0 ORDER BY id")
            tasks = c.fetchall()
        conn.commit()

        failed = False
        print(f"[{_now_str()}] [Rebuild] {len(tasks)} pending tasks")
        for task in tasks:
            report_date = str(task['report_date'])
            task_type = task['task_type']
            print(f"  [{task_type}] {report_date} ...", end=" ")
            try:
                if task_type == 'business':
                    # 旧任务只有日期。按当前账户拆分并与旧任务确认一起提交，避免整店首次生成。
                    with conn.cursor() as c:
                        targets = [a for _, _, a in accounts(c) if calendar.supported(a)]
                        if not targets:
                            conn.rollback()
                            print("暂无可核算店铺，保留待办")
                            continue
                        for account in targets:
                            changes.enqueue(c, account, [report_date])
                elif task_type == 'advertising':
                    generate_advertising_daily(report_date)
                with conn.cursor() as c:
                    c.execute("UPDATE report_rebuild_tasks SET status=1 WHERE id=%s", (task['id'],))
                conn.commit()
                print("已转入逐店队列，未生成日期等待 reports" if task_type == 'business' else "OK")
            except Exception as e:
                conn.rollback()
                failed = True
                print(f"FAIL: {type(e).__name__}")
                if task_type == 'business':
                    continue
                try:
                    with conn.cursor() as c:
                        c.execute("UPDATE report_rebuild_tasks SET status=2 WHERE id=%s", (task['id'],))
                    conn.commit()
                except Exception:
                    conn.rollback()
        conn.commit()
        pending_failures = consume(conn, generate_queued, refresh=generate_sku_sales)
        return int(failed or bool(pending_failures))
    finally:
        conn.close()
