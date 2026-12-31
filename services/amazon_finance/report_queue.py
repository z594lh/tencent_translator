"""经营日报的逐店变更队列。首次生成和历史重算共用版本确认。"""
from services.business_reports.calendar import DAY, closed_day, supported
from .accounts import accounts, active_account


_PUBLISHED = """EXISTS (SELECT 1 FROM report_business b
    WHERE b.shop_id=q.shop_id AND b.report_date=q.report_date AND b.report_type='daily')"""
_VERSION = ' WHERE scope_id=%s AND shop_id=%s AND report_date=%s AND change_id=%s'


def _bindings(cur):
    return tuple((sid, a.scope) for sid, _, a in accounts(cur) if supported(a))


def _version(row):
    return row['scope_id'], row['shop_id'], row['report_date'], row['change_id']


def _pending(cur, bindings, cutoff, *, published, limit):
    # 先按店铺和日期分流再限量，未首算的日期不挤占历史重算名额。
    if not bindings:
        return []
    condition = _PUBLISHED if published else 'NOT ' + _PUBLISHED
    cur.execute(f"""SELECT q.scope_id,q.shop_id,q.report_date,q.change_id
        FROM amazon_finance_report_queue q
        WHERE (q.shop_id,q.scope_id) IN %s AND q.report_date<=%s AND {condition}
        ORDER BY q.requested_at,q.attempts,q.shop_id,q.report_date LIMIT %s""",
        (bindings, cutoff, limit))
    return cur.fetchall()


def initial_work(cur, first, last, limit=20):
    """主任务的窗口内版本快照，以及更早因迟到数据需要首次生成的店日。"""
    bindings = _bindings(cur)
    if not bindings:
        return [], []
    cur.execute("""SELECT scope_id,shop_id,report_date,change_id FROM amazon_finance_report_queue
        WHERE (shop_id,scope_id) IN %s AND report_date BETWEEN %s AND %s""", (bindings, first, last))
    recent = cur.fetchall()
    return recent, _pending(cur, bindings, first - DAY, published=False, limit=limit)


def still_pending(cur, row, *, published):
    """取得日期锁后，在核算事务中再次检查版本和首算归属。"""
    condition = _PUBLISHED if published else 'NOT ' + _PUBLISHED
    cur.execute("SELECT 1 FROM amazon_finance_report_queue q" + _VERSION + " AND " + condition, _version(row))
    if not cur.fetchone():
        return False
    if active_account(cur, row['shop_id']).scope != row['scope_id']:
        raise ValueError('店铺配置已变化')
    return True


def _finish(cur, rows, *, retry=False):
    if not rows:
        return
    action = ("UPDATE amazon_finance_report_queue SET attempts=attempts+1,requested_at=UTC_TIMESTAMP()"
              if retry else "DELETE FROM amazon_finance_report_queue")
    cur.executemany(action + _VERSION, [_version(row) for row in rows])


def finish_initial(cur, completed, failed, refreshed):
    """只确认核算及 SKU 汇总均已成功的原版本。失败的旧日补算排到队尾。"""
    bindings = set(_bindings(cur))
    ready = [r for r in completed if r['shop_id'] in refreshed and (r['shop_id'], r['scope_id']) in bindings]
    _finish(cur, ready)
    _finish(cur, failed, retry=True)


def consume(db, generate, limit=20, refresh=None):
    with db.cursor() as cur:
        rows = _pending(cur, _bindings(cur), closed_day(), published=True, limit=limit)
        db.commit()
        failures = 0
        ready = {}
        for row in rows:
            sid, day = row['shop_id'], str(row['report_date'])
            try:
                result = generate(row, published=True)
                if result.get('status') == 'superseded':
                    continue
                if result.get('status') != 'success' or result.get('shops_processed') != 1:
                    raise RuntimeError('日报未生成')
                ready.setdefault(sid, []).append(row)
                print(f'[财务] 店铺 {sid} {day} 经营与 SKU 日报已重算')
            except Exception as exc:
                db.rollback()
                failures += 1
                _finish(cur, [row], retry=True)
                print(f'[财务] 店铺 {sid} {day} 重算失败，保留待办 {type(exc).__name__}')
            db.commit()
        for sid, items in ready.items():
            try:
                if active_account(cur,sid).scope != items[0]['scope_id']:
                    raise ValueError('汇总前店铺身份已变化')
                db.commit()
                if refresh:
                    summary = refresh(str(closed_day()), shop_id=sid)
                    if summary.get('status')!='success' or summary.get('shops_processed')!=1:
                        raise RuntimeError('SKU 汇总未生成')
                _finish(cur, items)
            except Exception as exc:
                db.rollback()
                failures += 1
                _finish(cur, items, retry=True)
                print(f'[经营] 店铺 {sid} SKU汇总刷新失败，保留待办 {type(exc).__name__}')
            db.commit()
        return failures

