"""所有任务和网页共用的同步编排。按页落库，绝不按店遍历历史订单明细。"""
from datetime import datetime, timedelta
from decimal import DecimalException

from integrations.amazon import orders as api
from services.incident_center import report
from services.incident_center.business import sync_result
from services.shops.clients import get_sp_api_client
from . import checkpoint, mapper, repository
from .events import dispatch


def _page(a, raw, result):
    snapshots, failed = {}, {}
    for order in raw:
        oid = mapper.identifier(order['orderId'])
        if order.get('salesChannel',{}).get('marketplaceId')!=a.market:
            raise ValueError('账户站点不一致')
        if oid in failed:
            continue
        try:
            current = mapper.snapshot(a,order)
            if oid in snapshots and current!=snapshots[oid]:
                raise ValueError('同页重复订单冲突')
            snapshots[oid] = current
        except (KeyError,TypeError,ValueError,AttributeError,DecimalException,OverflowError):
            failed[oid] = 'invalid_snapshot'
            snapshots.pop(oid,None)
    result['total_fetched'] += len(raw)
    events,saved,recovered = repository.save_page(a,snapshots,failed)
    result['synced_count'] += saved
    result['failed'] += len(failed)
    result['items_synced'] += sum(len(rows) for key,(_,rows) in snapshots.items() if key not in failed)
    for oid in list(failed)+recovered:
        sync_result('orders','incomplete','订单数据不完整，已保留原记录并安排复查',
                    a.id,oid in failed,scope=a.scope,market=a.market,ref=oid,
                    order_id=oid,reason=failed.get(oid))
    dispatch(events, a)


def _run(a,mode,since,until,oid,statuses,result):
    client = get_sp_api_client(a.id)
    if (client.seller_id,client.marketplace_id,client.credential_group_id,client.region)!=(
            a.seller,a.market,a.credential,a.region):
        raise RuntimeError('账户不匹配')
    if oid:
        _page(a,[api.fetch(client,oid)],result)
        return
    # 长时间离线逐日追赶；成功窗口可独立恢复。按更新时间查询包含过去下单的迟付单。
    while since<until:
        end = min(since+timedelta(days=1),until) if mode=='recent' else until
        pages = api.search(client,since,end,created=mode=='created',statuses=statuses)
        for page in pages:
            _page(a,page,result)
        if mode=='recent':
            checkpoint.advance(a,end)
        since = end
    if mode=='recent':
        for key in checkpoint.due(a):
            try:
                order = api.fetch(client,key)
            except Exception as exc:
                repository.save_page(a,{}, {key:'retry_failed'})
                sync_result('orders','incomplete','订单补查未完成，已保留原记录',a.id,True,
                            scope=a.scope,market=a.market,ref=key,order_id=key,error=exc)
                result['failed'] += 1
                if getattr(getattr(exc,'response',None),'status_code',None) in (401,403,429):
                    raise
                continue
            _page(a,[order],result)


def synchronize(a,mode,*,since=None,until=None,oid=None,statuses=None):
    result = dict(state='running',total_fetched=0,synced_count=0,items_synced=0,failed=0)
    if not oid:
        until = until or datetime.utcnow().replace(microsecond=0)-timedelta(minutes=3)
        since = since or until-timedelta(days={'recent':1,'week':7,'month':30}.get(mode,7))
    run_id = None
    try:
        with checkpoint.lock(a.id):
            run_id,since = checkpoint.start(a,mode,oid,since,until)
            try:
                _run(a,mode,since,until,oid,statuses,result)
                result['state'] = 'partial' if result['failed'] else ('success' if result['synced_count'] else 'unchanged')
            except Exception:
                result['state'] = 'partial' if result['synced_count'] else 'failed'
                result['failed'] += 1
                raise
            finally:
                checkpoint.finish(run_id,result)
    except checkpoint.Busy:
        result['state'] = 'busy'
    except Exception as exc:
        if not run_id:
            result.update(state='failed',failed=1)
        elif result['state'] in ('success','unchanged'):
            result.update(state='partial',failed=1)
        report('orders','read_failed','订单批次中断，请核查同步记录',shop_id=a.id,scope=a.scope,
               market=a.market,stage=mode,ref=run_id,order_id=oid,error=exc)
    return result
