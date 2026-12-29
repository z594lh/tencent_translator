from core.time import local_timestamp as _now_str
from core.database import get_db_connection
from services.amazon_finance.report_queue import consume
from services.business_reports.sku_sales import generate_sku_sales
from services.business_reports.daily import generate_business_daily
from services.advertising.reports.daily import generate_advertising_daily


def run():
    conn = get_db_connection()
    try:
        with conn.cursor() as c:
            c.execute("SELECT id, report_date, task_type FROM report_rebuild_tasks WHERE status = 0 ORDER BY id")
            tasks = c.fetchall()

        failed = False
        print(f"[{_now_str()}] [Rebuild] {len(tasks)} pending tasks")
        for task in tasks:
            report_date = str(task['report_date'])
            task_type = task['task_type']
            print(f"  [{task_type}] {report_date} ...", end=" ")
            try:
                if task_type == 'business':
                    generate_business_daily(report_date)
                elif task_type == 'advertising':
                    generate_advertising_daily(report_date)
                with conn.cursor() as c:
                    c.execute("UPDATE report_rebuild_tasks SET status=1 WHERE id=%s", (task['id'],))
                conn.commit()
                print("OK")
            except Exception as e:
                failed = True
                print(f"FAIL: {e}")
                try:
                    with conn.cursor() as c:
                        c.execute("UPDATE report_rebuild_tasks SET status=2 WHERE id=%s", (task['id'],))
                    conn.commit()
                except:
                    pass
        conn.commit()
        pending_failures = consume(conn, generate_business_daily, refresh=generate_sku_sales)
        return int(failed or bool(pending_failures))
    finally:
        conn.close()
