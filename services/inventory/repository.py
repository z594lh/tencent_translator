"""库存账户与写入边界。账户键由迁移视图生成，换绑后旧数据不可见。"""
from contextlib import contextmanager
from dataclasses import replace

from services.amazon_finance.accounts import accounts, active_account
from core.database import get_db_connection


class Busy(RuntimeError):
    pass


def account(cur, sid, lock=False):
    if lock:
        cur.execute("SELECT id FROM amazon_shops WHERE id=%s FOR UPDATE", (sid,))
    a = active_account(cur, sid)
    cur.execute("SELECT binding_key FROM v_inventory_accounts WHERE shop_id=%s AND status=1", (sid,))
    return replace(a, scope=cur.fetchone()['binding_key'])


def workspace_accounts(cur):
    """沿用单店的账户校验，仅允许当前绑定参与跨店合计。"""
    cur.execute("SELECT shop_id,binding_key FROM v_inventory_accounts WHERE status=1")
    keys = {r['shop_id']:r['binding_key'] for r in cur.fetchall()}
    shops, skipped = {}, []
    for sid, name, a in accounts(cur):
        if a and keys.get(sid):
            shops[sid] = replace(a,scope=keys[sid])
        else:
            skipped.append(name)
    return shops, skipped


@contextmanager
def session(sid, write=False, *, download=False):
    """下载按店铺防重。周转和策略只在本地事务中串行，下载期间仍可读取上次完整库存。"""
    db = get_db_connection()
    key = f'inventory_{sid}'
    try:
        with db.cursor() as cur:
            if download:
                cur.execute('SELECT GET_LOCK(%s,0) acquired', (key,))
                if not cur.fetchone()['acquired']:
                    raise Busy('本店库存任务正在运行，请稍后再试')
            yield db,cur,account(cur,sid,write)
            if write:
                db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        # 独立连接关闭即释放 MySQL 命名锁
        db.close()


def inbound(row):
    return sum(row['inbound_'+stage+'_quantity'] for stage in ('working','shipped','receiving'))


def publish(cur, a, rows, run, now):
    if not rows:
        return
    columns = list(next(iter(rows.values())))
    values = ','.join(['%s']*len(columns))
    updates = ','.join(f'{k}=VALUES({k})' for k in columns)
    cur.executemany(f"""INSERT INTO amazon_inventory(shop_id,binding_key,marketplace_id,{','.join(columns)},sync_time)
        VALUES (%s,%s,%s,{values},NOW()) ON DUPLICATE KEY UPDATE {updates},sync_time=NOW(),missing_since=NULL""",
        [(a.id,a.scope,a.market,*(r[k] for k in columns)) for r in rows.values()])
    day = a.local(now).date()
    cur.executemany("""INSERT INTO amazon_inventory_daily
        (shop_id,binding_key,seller_sku,snapshot_date,asin,fn_sku,run_id,observed_at,available,inbound,reserved,unsellable)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON DUPLICATE KEY UPDATE asin=VALUES(asin),fn_sku=VALUES(fn_sku),run_id=VALUES(run_id),
        observed_at=VALUES(observed_at),available=VALUES(available),inbound=VALUES(inbound),
        reserved=VALUES(reserved),unsellable=VALUES(unsellable)""",
        [(a.id,a.scope,sku,day,r['asin'],r['fn_sku'],run,now,r['fulfillable_quantity'],inbound(r),
          r['reserved_total'],r['unfulfillable_total']) for sku,r in rows.items()])
