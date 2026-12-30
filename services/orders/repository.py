"""一页订单、完整明细、报表脏日期及补偿在同一事务内提交。"""
from core.database import transaction
from services.amazon_finance.accounts import active_account
from services.business_reports import changes


class InvalidSnapshot(ValueError):
    """有订单号，可单独补查，不可用残缺返回覆盖旧订单。"""


def check_binding(cur, account, *, bind=False):
    if active_account(cur, account.id).scope != account.scope:
        raise RuntimeError('订单同步期间账户已变化')
    if bind:
        cur.execute("""INSERT INTO amazon_order_sync_checkpoints(shop_id,scope_id,marketplace_id)
            VALUES (%s,%s,%s) ON DUPLICATE KEY UPDATE shop_id=shop_id""",
            (account.id,account.scope,account.market))
    cur.execute("SELECT scope_id,synced_until FROM amazon_order_sync_checkpoints WHERE shop_id=%s",
                (account.id,))
    row = cur.fetchone()
    if row and row['scope_id'] != account.scope:
        raise RuntimeError('订单账户绑定变更，请先复核历史归属')
    return row and row['synced_until']


def _upsert(cur, table, rows):
    # 表和列来自固定映射，不使用上游字段名。未请求的字段保留旧值。
    if not rows:
        return
    columns = tuple(rows[0])
    immutable = {'shop_id','marketplace_id','amazon_order_id','order_item_id'}
    updates = [f'{k}=VALUES({k})' for k in columns if k not in immutable]
    query = (f"INSERT INTO {table} ({','.join(columns)},sync_time) "
             f"VALUES ({','.join(['%s']*len(columns))},NOW()) "
             f"ON DUPLICATE KEY UPDATE {','.join(updates)},sync_time=NOW()")
    cur.executemany(query, [tuple(r[k] for k in columns) for r in rows])


def _preserve(new, old):
    if old:
        for k in new:
            # 本次已给出完整商品价时，以本次收费明细为准，避免保留已取消的旧运费。
            if new.get('item_price_amount') is not None and k.endswith(('_amount','_currency_code')):
                continue
            if new[k] is None and k not in ('replaced_order_id','buyer_cancel_reason'):
                new[k] = old[k]


def _validate(header, lines, old, existing):
    if old:
        if old['marketplace_id'] != header['marketplace_id'] or old['purchase_date'] != header['purchase_date']:
            raise InvalidSnapshot()
        if old['last_update_date'] and old['last_update_date'] > header['last_update_date']:
            raise InvalidSnapshot()
        if old['order_status'] == 'Canceled' and header['order_status'] != 'Canceled':
            raise InvalidSnapshot()
        if old['order_total_currency_code'] and header['order_total_currency_code'] and (
                old['order_total_currency_code']!=header['order_total_currency_code']):
            raise InvalidSnapshot()
        if old['order_status']=='Shipped' and header['order_status'] in ('Pending','Unshipped','PendingAvailability'):
            raise InvalidSnapshot()
    if existing.keys() - {r['order_item_id'] for r in lines}:
        raise InvalidSnapshot()
    for row in lines:
        past = existing.get(row['order_item_id'])
        if past:
            for key in ('seller_sku','asin','marketplace_id','item_price_currency_code'):
                if past[key] and row[key] and past[key] != row[key]:
                    raise InvalidSnapshot()
            if past['item_price_amount'] is not None and row['item_price_amount'] is None and header['order_status'] != 'Canceled':
                raise InvalidSnapshot()
        _preserve(row,past)
    _preserve(header,old)


def _different(row, old):
    return not old or any(v != old[k] for k,v in row.items())


def save_page(account, snapshots, failures):
    """仅按本页编号批量锁定。任何数据库错误回滚整页，调用方不得推进水位。"""
    sid = account.id
    keys = tuple(sorted(set(snapshots) | set(failures)))
    if not keys:
        return [], 0, []
    events, headers, items, done = [], [], [], []
    with transaction(write=True) as cur:
        cur.execute("SELECT id FROM amazon_shops WHERE id=%s FOR UPDATE",(sid,))
        cur.fetchone()
        check_binding(cur, account, bind=True)
        before = changes.orders(cur,account,keys) if changes.supported(account) else {}
        previous, grouped = {}, {}
        if snapshots:
            header, lines = next(iter(snapshots.values()))
            cur.execute(f"""SELECT {','.join(header)},items_sync_time FROM amazon_orders
                WHERE shop_id=%s AND amazon_order_id IN %s FOR UPDATE""",(sid,keys))
            previous = {r['amazon_order_id']:r for r in cur.fetchall()}
            cur.execute(f"""SELECT {','.join(lines[0])} FROM amazon_order_items
                WHERE shop_id=%s AND amazon_order_id IN %s FOR UPDATE""",(sid,keys))
            for r in cur.fetchall():
                grouped.setdefault(r['amazon_order_id'],{})[r['order_item_id']] = r

        item_changes = set()
        for oid,(header,lines) in snapshots.items():
            old = previous.get(oid)
            existing = grouped.get(oid,{})
            try:
                _validate(header,lines,old,existing)
            except InvalidSnapshot:
                failures[oid] = 'snapshot_conflict'
                continue
            done.append(oid)
            modified = [r for r in lines if _different(r,existing.get(r['order_item_id']))]
            if not modified and not _different(header,old) and old['items_sync_time']:
                continue
            headers.append(header)
            items.extend(modified)
            for line in modified:
                past = existing.get(line['order_item_id'])
                if not past or any(line[k]!=past[k] for k in (
                        'asin','seller_sku','quantity_ordered','quantity_shipped','item_price_amount',
                        'item_price_currency_code','promotion_discount_amount','promotion_discount_currency_code')):
                    item_changes.add(oid)
            if not old or (old['order_status']!='Canceled' and header['order_status']=='Canceled'):
                events.append((not old,header,lines))

        _upsert(cur,'amazon_orders',headers)
        _upsert(cur,'amazon_order_items',items)
        if headers:
            ids = tuple(h['amazon_order_id'] for h in headers)
            cur.execute("""UPDATE amazon_orders SET items_sync_time=NOW()
                WHERE shop_id=%s AND amazon_order_id IN %s""",(sid,ids))
            if changes.supported(account):
                for key in item_changes:
                    before.pop(key,None)
                changes.changed_orders(cur,account,keys,before)
        if failures:
            cur.executemany("""INSERT INTO amazon_order_sync_pending(scope_id,amazon_order_id,reason,retry_at)
                VALUES(%s,%s,%s,UTC_TIMESTAMP()+INTERVAL 15 MINUTE)
                ON DUPLICATE KEY UPDATE reason=VALUES(reason),
                retry_at=TIMESTAMPADD(MINUTE,LEAST(1440,15*POW(2,LEAST(7,attempts))),UTC_TIMESTAMP()),
                attempts=attempts+1""",[(account.scope,k,v) for k,v in failures.items()])
        recovered = []
        if done:
            cur.execute("""SELECT amazon_order_id FROM amazon_order_sync_pending
                WHERE scope_id=%s AND amazon_order_id IN %s""",(account.scope,tuple(done)))
            recovered = [r['amazon_order_id'] for r in cur.fetchall()]
            if recovered:
                cur.execute("DELETE FROM amazon_order_sync_pending WHERE scope_id=%s AND amazon_order_id IN %s",
                            (account.scope,tuple(recovered)))
    return events,len(headers),recovered
