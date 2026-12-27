"""按店铺独立同步。增量水位只在该时间窗完整落库后推进，分支失败不清空旧数据。"""
from datetime import datetime,timedelta
import csv
import io
import time

from services.mysql_service import get_db_connection
from .accounts import accounts
from .client import FinanceClient,REPORT_TYPE
from .ledger import import_history,store
from .settlements import ownership,report_lines,save_groups,save_report


def checkpoint(cur,a,name,start=None,end=None,issue=None):
    cur.execute("""INSERT INTO amazon_finance_progress
        (scope_id,component,updated_at,covered_from,covered_to,issue) VALUES (%s,%s,UTC_TIMESTAMP(),%s,%s,%s)
        ON DUPLICATE KEY UPDATE updated_at=VALUES(updated_at),covered_from=VALUES(covered_from),
        covered_to=VALUES(covered_to),issue=VALUES(issue)""",(a.scope,name,start,end,issue))


def progress(cur,a,name):
    cur.execute('SELECT * FROM amazon_finance_progress WHERE scope_id=%s AND component=%s',(a.scope,name))
    return cur.fetchone() or {}


def earliest(cur,a,end):
    cur.execute('SELECT MIN(posted_at) AS first FROM amazon_finance_events WHERE scope_id=%s',(a.scope,))
    return min(cur.fetchone()['first'] or end,end-timedelta(days=180))-timedelta(days=1)


def sync_account(db,a,*,local=False,backfill=False):
    cur = db.cursor()
    now = datetime.utcnow().replace(microsecond=0)
    end = now-timedelta(minutes=6)
    failures = []

    def run(name,action):
        try:
            action()
            db.commit()
            print(f'店铺 {a.id} {name} 完成',flush=True)
        except Exception as exc:
            db.rollback()
            status = getattr(getattr(exc,'response',None),'status_code','')
            msg = f'{type(exc).__name__} {status}，未完整同步，请重试'
            cur.execute("""INSERT INTO amazon_finance_progress(scope_id,component,issue) VALUES (%s,%s,%s)
                ON DUPLICATE KEY UPDATE issue=VALUES(issue)""",(a.scope,name,msg))
            db.commit()
            failures.append(name)
            print(f'店铺 {a.id} {name} {msg}',flush=True)

    def seed():
        _,missing = import_history(cur,a)
        checkpoint(cur,a,'history',issue=f'{missing} 条历史交易未确认卖家或站点' if missing else None)

    if not progress(cur,a,'history').get('updated_at') or local:
        run('history',seed)
    if local:
        return failures
    client = FinanceClient(a)
    first = earliest(cur,a,end)

    def events():
        state = progress(cur,a,'events')
        previous = state.get('covered_to')
        # 新开店铺也要自动初始化历史。中断后从已提交窗口向前重叠一小时恢复。
        if backfill or not previous:
            start = initial = first
        else:
            start = min(previous,end-timedelta(days=4))-timedelta(hours=1)
            initial = min(start,state.get('covered_from') or start)
        while start < end:
            stop = min(start+timedelta(days=30),end)
            batch = []
            for tx in client.transactions(start,stop):
                meta = tx.get('sellingPartnerMetadata') or {}
                market = meta.get('marketplaceId') or (tx.get('marketplaceDetails') or {}).get('marketplaceId')
                if market and market != a.market:
                    continue
                batch.append(tx)
                if len(batch)==200:
                    if store(cur,a,batch,'api')[1]:
                        raise ValueError('卖家或站点待核对')
                    batch = []
            if store(cur,a,batch,'api')[1]:
                raise ValueError('卖家或站点待核对')
            checkpoint(cur,a,'events',initial,stop,'历史同步尚未完成' if stop<end else None)
            db.commit()
            if stop==end:
                break
            start = stop-timedelta(seconds=1)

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
    run('groups',groups)
    run('reports',reports)
    return failures


def sync(*,local=False,backfill=False,shop_id=None):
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
                    print(f'店铺 {sid} 站点配置缺失或重复，跳过')
                    failed = True
                    continue
                lock = 'shop_finance_'+str(sid)
                cur.execute('SELECT GET_LOCK(%s,0) acquired',(lock,))
                if not cur.fetchone()['acquired']:
                    print(f'店铺 {sid} 正在同步')
                    failed = True
                    continue
                try:
                    if sync_account(db,a,local=local,backfill=backfill):
                        failed = True
                except Exception as exc:
                    db.rollback()
                    failed = True
                    print(f'店铺 {sid} 财务同步异常 {type(exc).__name__}',flush=True)
                finally:
                    cur.execute('SELECT RELEASE_LOCK(%s)',(lock,))
    finally:
        db.close()
    return not failed
