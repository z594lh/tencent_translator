"""网页和定时任务共用同一批次。抓取期间只持有店铺命名锁。"""
from datetime import datetime

from services.notifications.events import fire
from services.incident_center import check, report
from . import client, repository


def sync(shop_id, seller_skus=None, start_date_time=None):
    mode = client.validate(seller_skus,start_date_time)
    events = []
    with repository.session(shop_id, write=True, download=True) as (db,cur,a):
        cur.execute("""UPDATE amazon_inventory_sync_runs SET status='failed',finished_at=UTC_TIMESTAMP(),
            error_message='上次进程中断' WHERE binding_key=%s AND status='running'""",(a.scope,))
        cur.execute("""INSERT INTO amazon_inventory_sync_runs (shop_id,binding_key,mode,status,started_at)
            VALUES (%s,%s,%s,'running',UTC_TIMESTAMP())""", (shop_id,a.scope,mode))
        run = cur.lastrowid
        db.commit()
        pages = 0
        try:
            rows,pages = client.read(a,seller_skus,start_date_time)
            if repository.account(cur,shop_id,lock=True).scope != a.scope:
                raise client.InventoryError('同步期间店铺绑定发生变更')
            cur.execute("""SELECT seller_sku,fulfillable_quantity,last_updated_time,asin,fn_sku
                FROM amazon_inventory WHERE binding_key=%s FOR UPDATE""",(a.scope,))
            old = {r['seller_sku']:r for r in cur.fetchall()}
            if not rows and ((mode=='full' and old) or mode=='sku'):
                raise client.InventoryError('库存响应意外为空，保留上次成功数据')
            missing = old.keys()-rows.keys() if mode=='full' else set()
            now = datetime.utcnow()
            if missing:
                cur.executemany("""UPDATE amazon_inventory SET missing_since=COALESCE(missing_since,%s)
                    WHERE binding_key=%s AND seller_sku=%s""", [(now,a.scope,sku) for sku in missing])
            for sku,row in rows.items():
                prev = old.get(sku)
                same_item = prev and (prev['asin'],prev['fn_sku']) == (row['asin'],row['fn_sku'])
                if same_item:
                    stamp = prev['last_updated_time']
                    if stamp and (not row['last_updated_time'] or stamp > row['last_updated_time']):
                        raise client.InventoryError('库存更新时间倒退或缺失，未覆盖原值')
                # 改绑商品或首次采集没有同一商品的上次观测，不能据此判断补货或断货。
                before = prev['fulfillable_quantity'] if same_item else None
                after = row['fulfillable_quantity']
                if before is not None and bool(before)!=bool(after):
                    events.append(dict(shop_id=shop_id,sku=sku,asin=row['asin'],product_name=row['product_name'],
                                       old_qty=before,new_qty=after))
            repository.publish(cur,a,rows,run,now)
            if events or missing:
                # 仅对当前商品核对缺项，历史行仍保留原始未返回时间，停用商品清空不报断货。
                cur.execute("""SELECT seller_sku,catalog_state FROM v_inventory_classified
                    WHERE binding_key=%s AND catalog_state<>'history'""",(a.scope,))
                states = {r['seller_sku']:r['catalog_state'] for r in cur.fetchall()}
                missing = missing.intersection(states)
                events = [event for event in events if states.get(event['sku'])=='active']
            cur.execute("""UPDATE amazon_inventory_sync_runs SET finished_at=UTC_TIMESTAMP(),status='success',
                pages=%s,item_count=%s,missing_count=%s WHERE id=%s""",(pages,len(rows),len(missing),run))
            db.commit()
        except Exception as exc:
            db.rollback()
            message = str(exc) if isinstance(exc,client.InventoryError) else f'库存同步异常（{type(exc).__name__}）'
            cur.execute("""UPDATE amazon_inventory_sync_runs SET finished_at=UTC_TIMESTAMP(),status='failed',
                error_message=%s,pages=%s WHERE id=%s AND status='running'""",(message,pages,run))
            db.commit()
            report('inventory','sync_failed','库存同步失败，原库存已保留',shop_id=shop_id,
                   market=a.market,scope=a.scope,error=exc,job_id=run,stage=mode)
            raise client.InventoryError(message) from exc
    if mode=='full':
        check('inventory','full',[
            dict(code='sku_missing',title='全量库存未返回在管商品',ref=sku,sku=sku,job_id=run)
            for sku in missing],shop_id=shop_id,market=a.market,scope=a.scope)
    for event in events:
        fire('inventory_stock_changed', market=a.market, scope=a.scope, shop=a.name, **event)
    return dict(run_id=run,synced_count=len(rows),total_fetched=len(rows),pages=pages,missing_count=len(missing))
