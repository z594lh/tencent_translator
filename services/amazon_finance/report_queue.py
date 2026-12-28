"""账本变动后的购买日重算。只消费当前身份的任务，失败或计算期间再次变化则保留。"""
from services.business_reports.calendar import closed_day, supported
from .accounts import accounts, active_account


def consume(db, generate, limit=20, refresh=None):
    with db.cursor() as cur:
        scopes = tuple(a.scope for _, _, a in accounts(cur) if supported(a))
        if not scopes:
            return 0
        cur.execute("""SELECT scope_id,shop_id,report_date,change_id
            FROM amazon_finance_report_queue WHERE scope_id IN %s AND report_date<=%s
            ORDER BY requested_at,attempts,shop_id,report_date LIMIT %s""", (scopes, closed_day(), limit))
        rows = cur.fetchall()
        db.commit()
        failures = 0
        ready = {}
        for row in rows:
            sid, day = row['shop_id'], str(row['report_date'])
            predicate = ' WHERE scope_id=%s AND report_date=%s AND change_id=%s'
            args = (row['scope_id'], day, row['change_id'])
            try:
                if active_account(cur, sid).scope != row['scope_id']:
                    raise ValueError('店铺配置已变化')
                db.commit()
                result = generate(day, shop_id=sid)
                if result.get('status') != 'success' or result.get('shops_processed') != 1:
                    raise RuntimeError('日报未生成')
                ready.setdefault(sid, []).append(args)
                print(f'[财务] 店铺 {sid} {day} 经营与 SKU 日报已重算')
            except Exception as exc:
                db.rollback()
                failures += 1
                cur.execute("""UPDATE amazon_finance_report_queue
                    SET attempts=attempts+1,requested_at=UTC_TIMESTAMP()"""+predicate, args)
                print(f'[财务] 店铺 {sid} {day} 重算失败，保留待办 {type(exc).__name__}')
            db.commit()
        for sid, items in ready.items():
            try:
                if active_account(cur,sid).scope != items[0][0]:
                    raise ValueError('汇总前店铺身份已变化')
                db.commit()
                if refresh:
                    summary = refresh(str(closed_day()), shop_id=sid)
                    if summary.get('status')!='success' or summary.get('shops_processed')!=1:
                        raise RuntimeError('SKU 汇总未生成')
                cur.executemany('DELETE FROM amazon_finance_report_queue'+predicate, items)
            except Exception as exc:
                db.rollback()
                failures += 1
                cur.executemany("""UPDATE amazon_finance_report_queue
                    SET attempts=attempts+1,requested_at=UTC_TIMESTAMP()"""+predicate,items)
                print(f'[经营] 店铺 {sid} SKU汇总刷新失败，保留待办 {type(exc).__name__}')
            db.commit()
        return failures

