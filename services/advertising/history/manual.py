"""仅在用户明确选择当前活动或广告组后，读取单一类型的短期平台历史。"""
from time import monotonic
import requests

from services.shops.clients import get_ads_api_client
from . import events, repository as repo


PAGE_SIZE = 100
MAX_PAGES = 5


def _download(ctx, kind, spec, lo, hi):
    client = get_ads_api_client(ctx['shop_id'])
    if any(str(getattr(client, k)) != str(ctx[k])
           for k in ('region', 'profile_id', 'marketplace_id', 'credential_group_id')):
        raise repo.HistoryError('广告授权已变化，请刷新后重试', 409)
    rows = []
    expected = None
    deadline = monotonic() + 25
    for page in range(MAX_PAGES):
        if page and monotonic() >= deadline:
            break
        try:
            result = client.get_change_history({kind: spec}, lo, hi, PAGE_SIZE, page)
        except requests.HTTPError as exc:
            if getattr(exc.response, 'status_code', None) == 429:
                raise repo.HistoryError('亚马逊暂时限流，本次未保存，稍后可手动重试', 429) from None
            raise
        total = result.get('totalRecords',result.get('totalResults')) if isinstance(result,dict) else None
        items = result.get('events') if isinstance(result,dict) else None
        if (type(total) is not int or total < 0 or not isinstance(items,list)
                or expected is not None and total != expected
                or len(items) != min(PAGE_SIZE,total-len(rows))):
            raise repo.HistoryError('历史分页不完整或总数发生变化，本次未保存', 502)
        if total > MAX_PAGES * PAGE_SIZE:
            break
        expected = total
        rows.extend(items)
        if len(rows) == total:
            return rows
    raise repo.HistoryError('本次范围内记录过多或查询耗时过长，未保存，请缩短日期范围', 422)


def _save(ctx, kind, spec, rows, lo, hi):
    with repo.transaction() as cur:
        normalized = [events.normalize_event(cur,ctx,item,lo,hi) for item in rows]
        if len({e['fingerprint'] for e in normalized}) != len(rows):
            raise repo.HistoryError('平台历史出现重复记录，本次未保存', 502)
        for event in normalized:
            wire_kind = 'PRODUCT_TARGETING' if event['entity_type']=='NEGATIVE_PRODUCT_TARGETING' else event['entity_type']
            if wire_kind != kind or ('eventTypeIds' in spec and event['entity_id'] not in spec['eventTypeIds']):
                raise repo.HistoryError('平台事件与本次补查范围不符，本次未保存', 502)
        # 所有候选先入库，再按前后值、时间和双向唯一性关联。缺页或任何失败均整体回滚。
        added = sum(repo.save_event(cur,ctx,e) for e in normalized)
        linked = sum(repo.save_event(cur,ctx,e,allow_merge=True) for e in normalized)
    return {'received':len(rows), 'saved':added, 'reconciled':linked}


def fetch(ctx, kind, lo, hi):
    spec = events.event_filter(ctx, kind)
    with repo.manual_lock(ctx):
        rows = _download(ctx,kind,spec,lo,hi)
        current = repo.account(ctx['shop_id'])
        if any(str(current[k]) != str(ctx[k]) for k in ('shop_id','region','profile_id','marketplace_id','credential_group_id')):
            raise repo.HistoryError('补查期间广告账户已变化，本次未保存',409)
        return _save(ctx,kind,spec,rows,lo,hi)
