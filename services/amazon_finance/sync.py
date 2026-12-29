"""按店铺独立同步。增量水位只在该时间窗完整落库后推进，分支失败不清空旧数据。"""
from datetime import datetime,timedelta
import csv
import io
import time

from core.database import get_db_connection
from services.incident_center.business import sync_result
from .accounts import accounts,locked_account,FinanceBusy
from .client import FinanceClient,REPORT_TYPE
from .daily import InconsistentLedger
from .daily_build import rebuild
from .transactions import checkpoint,progress,incremental,review_history,review_pending
from .offline import rebuild_orders
from .orders.fees import refresh_rates
from .settlements import ownership,report_lines,save_groups,save_report


def earliest(cur,a,end):
    cur.execute('SELECT MIN(posted_at) AS first FROM amazon_finance_events WHERE scope_id=%s',(a.scope,))
    return min(cur.fetchone()['first'] or end,end-timedelta(days=180))-timedelta(days=1)


def sync_account(db,a,*,offline=None,backfill=False,rebuild_daily=False):
    cur = db.cursor()
    now = datetime.utcnow().replace(microsecond=0)
    end = now-timedelta(minutes=6)
    failures = []

    def run(name,action):
        try:
            action()
            db.commit()
            sync_result('finance',name,'财务同步未完成',a.id,False,market=a.market,scope=a.scope)
            print(f'店铺 {a.id} {name} 完成',flush=True)
        except Exception as exc:
            db.rollback()
            sync_result('finance',name,'财务同步未完成 · '+name,a.id,True,market=a.market,scope=a.scope,
                        level='critical',error=exc)
            status = getattr(getattr(exc,'response',None),'status_code','')
            msg = f'{type(exc).__name__} {status}，未完整同步，请重试'
            if isinstance(exc,InconsistentLedger):
                msg = str(exc)
            cur.execute("""INSERT INTO amazon_finance_progress(scope_id,component,issue) VALUES (%s,%s,%s)
                ON DUPLICATE KEY UPDATE issue=VALUES(issue)""",(a.scope,name,msg))
            db.commit()
            failures.append(name)
            print(f'店铺 {a.id} {name} {msg}',flush=True)

    def rollup():
        count = rebuild(db,cur,a,force=rebuild_daily or offline=='all')
        state = progress(cur,a,'daily')
        if count or state.get('issue') or not state.get('updated_at'):
            checkpoint(cur,a,'daily')

    def orders():
        rebuild_orders(cur,a)
        checkpoint(cur,a,'orders')
        checkpoint(cur,a,'rates')

    if offline or rebuild_daily:
        if offline in ('orders','all'):
            run('orders',orders)
        if offline=='rates':
            def rates():
                refresh_rates(cur,a)
                checkpoint(cur,a,'rates')
            run('rates',rates)
        if not failures and (rebuild_daily or offline=='all'):
            run('daily',rollup)
        return failures

    client = None
    initialized = progress(cur,a,'events').get('covered_to')
    first = earliest(cur,a,end)

    def events():
        nonlocal client
        client = FinanceClient(a)
        incremental(db,cur,a,client,first,end,backfill)

    def groups():
        start = first-timedelta(days=35)
        rows = list(client.groups(start,end))
        finished = datetime.utcnow().replace(microsecond=0)
        _,missing = save_groups(cur,a,rows,finished)
        checkpoint(cur,a,'groups',start,end,f'{missing} 个流水批次未关联结算组' if missing else None)

    def reports():
        _,owners = ownership(cur,a)
        cur.execute('SELECT report_id FROM amazon_settlement_items WHERE scope_id=%s AND line_no=0',(a.scope,))
        seen = {r['report_id'] for r in cur.fetchall()}
        cur.execute('SELECT report_id,settlement_id FROM amazon_finance_report_index WHERE scope_id=%s',(a.scope,))
        index = {r['report_id']:r['settlement_id'] for r in cur.fetchall()}
        db.commit()
        processed = set()
        docs = sorted(client.reports(a.market),key=lambda d:d['createdTime'],reverse=True)
        downloads = 0
        for doc in docs:
            rid = doc['reportId']
            if rid in index and (index[rid] not in owners or index[rid] in processed):
                continue
            if doc.get('reportType')!=REPORT_TYPE or doc.get('processingStatus')!='DONE':
                continue
            if rid in seen:
                cur.execute('SELECT settlement_id FROM amazon_settlement_items WHERE scope_id=%s AND report_id=%s LIMIT 1',(a.scope,rid))
                saved = cur.fetchone()
                if saved:
                    processed.add(saved['settlement_id'])
                continue
            # 初次导入最多连取四份，之后等额度恢复；不在最后一份之后空等。
            if downloads >= 4:
                time.sleep(61)
            downloads += 1
            document = client.document(doc['reportDocumentId'])
            key = next(csv.DictReader(io.StringIO(document),delimiter='\t'))['settlement-id']
            if not key:
                raise ValueError('报告缺少结算号')
            lines = report_lines(a,owners,rid,document)
            cur.execute("""INSERT INTO amazon_finance_report_index(scope_id,report_id,settlement_id)
                VALUES (%s,%s,%s) ON DUPLICATE KEY UPDATE settlement_id=VALUES(settlement_id)""",
                (a.scope,rid,key))
            if lines and lines[0][1] not in processed:
                save_report(cur,lines)
                processed.add(lines[0][1])
            db.commit()
        checkpoint(cur,a,'reports')

    run('events',events)
    if initialized and not backfill and not failures:
        run('pending_review',lambda:review_pending(cur,a,client,end))
        run('history_review',lambda:review_history(cur,a,client,end))
    run('daily',rollup)
    if client is not None:
        run('groups',groups)
        run('reports',reports)
    return failures


def sync(*,offline=None,backfill=False,shop_id=None,rebuild_daily=False):
    db = get_db_connection()
    failed = False
    try:
        with db.cursor() as cur:
            # 报告文档限流可能连续等待数分钟。仅延长任务自身会话，保持互斥锁有效。
            cur.execute('SET SESSION wait_timeout=3600')
            shops = list(accounts(cur))
            if shop_id is not None and not any(s[0]==shop_id for s in shops):
                raise ValueError('店铺不存在或未启用')
            for sid,_,a in shops:
                if shop_id is not None and sid!=shop_id:
                    continue
                if not a:
                    sync_result('finance','scope','财务店铺身份缺失或重复',sid,True,level='critical')
                    print(f'店铺 {sid} 站点配置缺失或重复，跳过')
                    failed = True
                    continue
                try:
                    with locked_account(db,cur,sid) as current:
                        failures = sync_account(db,current,offline=offline,backfill=backfill,rebuild_daily=rebuild_daily)
                    if failures:
                        failed = True
                    sync_result('finance','scope','财务店铺身份缺失或重复',sid,False)
                    if not failures and not offline and not rebuild_daily:
                        sync_result('finance','account','财务账户同步中断',sid,False,
                                    market=current.market,scope=current.scope)
                except Exception as exc:
                    if not isinstance(exc,FinanceBusy):
                        sync_result('finance','account','财务账户同步中断',sid,True,error=exc,level='critical',
                                    market=a.market,scope=a.scope)
                    failed = True
                    print(f'店铺 {sid} 财务同步异常 {type(exc).__name__}',flush=True)
    finally:
        db.close()
    return not failed
