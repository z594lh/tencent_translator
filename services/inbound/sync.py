"""定时任务与网页共用的只读采集流程。"""
from contextlib import closing

from core.database import get_db_connection
from services.shops.repository import get_shop_by_id
from services.shops.clients import get_sp_api_client
from .client import InboundAPI
from .repository import header, replace_snapshot, utc


class InboundBusy(ValueError):
    """其他同步仍在更新同店快照，不能并发覆盖。"""


def _acquire(cur, shop, wait_seconds):
    cur.execute('SELECT GET_LOCK(%s,%s) acquired', (f'inbound:{shop}', wait_seconds))
    acquired = cur.fetchone()['acquired']
    if acquired == 0:
        raise InboundBusy('该店铺正在同步，请稍后刷新')
    if acquired != 1:
        raise RuntimeError('入库同步锁不可用')


def pending(cur, shop, plans, deep):
    cur.execute("""
        SELECT p.inbound_plan_id,p.last_updated_at,p.sync_time,p.sync_error,p.status,
          EXISTS(SELECT 1 FROM amazon_inbound_shipments s WHERE s.shop_id=p.shop_id
            AND s.inbound_plan_id=p.inbound_plan_id AND s.status NOT IN
            ('CLOSED','DELETED','ABANDONED','CANCELLED')) open_ship,
          NOT EXISTS(SELECT 1 FROM amazon_inbound_shipments s WHERE s.shop_id=p.shop_id
            AND s.inbound_plan_id=p.inbound_plan_id) no_ship
        FROM amazon_inbound_plans p WHERE p.shop_id=%s
    """, (shop,))
    existing = {r['inbound_plan_id']: r for r in cur.fetchall()}
    changed, reviewing = [], []
    for pid, remote in plans.items():
        row = existing.get(pid)
        if (not row or not row['sync_time'] or row['sync_error'] or remote['status'] != row['status']
                or utc(remote['lastUpdatedAt']) != row['last_updated_at']):
            changed.append(pid)
        elif row['status'] != 'VOIDED' and (row['open_ship'] or (deep and row['no_ship'])):
            reviewing.append(pid)
    changed.sort(key=lambda pid: plans[pid]['lastUpdatedAt'], reverse=True)
    reviewing.sort(key=lambda pid: existing[pid]['sync_time'])
    todo = changed + reviewing
    # 列表可能滞后或翻页时发生变动。只按 ID 复核，不据此删除已知计划。
    todo.extend(pid for pid, row in existing.items() if pid not in plans and
                (row['sync_error'] or row['status'] not in ('VOIDED', 'CANCELLED')))
    return todo


def discover(client, shop, skus, listing_handlers):
    if not skus:
        return 0
    save, auto_products = listing_handlers
    with closing(get_db_connection()) as conn, conn.cursor() as cur:
        slots = ','.join(['%s'] * len(skus))
        cur.execute(f"SELECT sku FROM amazon_listings WHERE shop_id=%s AND marketplace_id=%s AND sku IN ({slots})",
                    [shop, client.marketplace_id, *skus])
        missing = skus - {r['sku'] for r in cur.fetchall()}
    added = []
    for sku in sorted(missing):
        try:
            item = client.get_listings_item(sku=sku, included_data=['summaries', 'attributes', 'issues'])
            if item.get('sku') == sku:
                count, error, _ = save(shop, client.marketplace_id, client.seller_id, [item])
                if count and not error:
                    added.append(sku)
        except Exception as exc:
            print(f'[入库] shop={shop} 发现商品失败 {type(exc).__name__}')
    if added:
        auto_products(shop, added)
    return len(missing) - len(added)


def sync(shop, listing_handlers, plan_id=None, deep=False, limit=None, *, wait_seconds=0):
    config = get_shop_by_id(shop)
    if not config or not all(config[k] for k in ('marketplace_id', 'region', 'seller_id', 'credential_group_id')):
        raise ValueError('请检查店铺、站点及授权配置')
    client = get_sp_api_client(shop)
    market = config['marketplace_id']
    if (client.marketplace_id != market or client.region != config['region'].lower()
            or client.seller_id != config['seller_id'] or client.credential_group_id != config['credential_group_id']):
        raise ValueError('店铺与授权信息不匹配')
    api = InboundAPI(client)
    errors, skus = [], set()
    with closing(get_db_connection()) as conn, conn.cursor() as cur:
        _acquire(cur, shop, wait_seconds)
        plans = {} if plan_id else api.plans()
        todo = [plan_id] if plan_id else pending(cur, shop, plans, deep)
        conn.commit()
        for pid in todo[:limit]:
            try:
                snapshot = api.snapshot(pid)
                api.stage = '保存计划及货件'
                conn.begin()
                replace_snapshot(cur, shop, market, *snapshot)
                conn.commit()
                if snapshot[0]['status'] != 'VOIDED':
                    skus.update(i['msku'] for i in snapshot[1])
            except Exception as exc:
                conn.rollback()
                code = getattr(getattr(exc, 'response', None), 'status_code', None)
                reason = str(exc) if type(exc) is ValueError else type(exc).__name__
                error = f'{api.stage} · {code or reason}'[:300]
                errors.append({'plan_id': pid, 'error': error})
                print(f'[入库] shop={shop} plan={pid} {error}')
                try:
                    if pid in plans:
                        # 已确认作废的计划即使历史明细取不到，也不能继续参与成本计算。
                        header(cur, shop, market, plans[pid], preserve=plans[pid]['status'] != 'VOIDED')
                    cur.execute("""UPDATE amazon_inbound_plans SET sync_error=%s
                                   WHERE shop_id=%s AND inbound_plan_id=%s""", (error, shop, pid))
                    conn.commit()
                except Exception as record_error:
                    conn.rollback()
                    print(f'[入库] shop={shop} plan={pid} 无法登记错误 {type(record_error).__name__}')
        # 失败不影响已经提交的计划，后续可由 Listing 同步补充。
        try:
            warnings = discover(client, shop, skus, listing_handlers)
        except Exception as exc:
            print(f'[入库] shop={shop} 商品发现异常 {type(exc).__name__}')
            warnings = 1
    return {'updated': len(todo[:limit]) - len(errors), 'errors': errors,
            'remaining': len(todo) - len(todo[:limit]), 'listing_warnings': warnings}
