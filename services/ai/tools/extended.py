"""补充商品级只读查询，复用日报、同步快照和入库视图。仅在调用时冻结，无外部请求。"""
from datetime import datetime, timezone
from services.ai import database
from services.ai.core.codec import digest
from services.ai.prompts.language import text
from services.ai.tools import data
from services.listing_performance.common import DomainError
from .domains import QUERIES

MAX_ROWS = 10000


def _query(cur, name, content):
    ident=content['identity']
    shop,market,asin,skus=ident['id'],ident['marketplace_id'],ident['asin'],ident['skus']
    account=(shop,market,ident['credential_group_id'],ident['region'])
    if not skus:
        return []
    cur.execute("""SELECT ads_profile_id FROM amazon_shops WHERE id=%s AND marketplace_id=%s
        AND credential_group_id=%s AND region=%s AND status=1""",account)
    shop_row=cur.fetchone()
    if not shop_row or str(shop_row['ads_profile_id'])!=str(ident.get('ads_profile_id')):
        raise DomainError(text('readers.invalid_parameters'),422)
    marks=','.join(['%s']*len(skus))
    start,end=content['time']['read_start'],content['time']['report_end']
    if name not in QUERIES:
        raise DomainError(text('readers.invalid_parameters'),422)
    scope=dict(ident=ident,shop=shop,market=market,asin=asin,skus=skus,account=account,
               shop_row=shop_row,marks=marks,start=start,end=end)
    return QUERIES[name](cur,name,scope)


def read(ctx,name,query):
    if query['window']!='all' or query['ref'] or getattr(ctx,'archive_only',False):
        raise DomainError(text('readers.invalid_parameters'),422)
    # 讨论中每次查询会重建上下文，商品快照在同一任务内保留。
    owner=getattr(ctx,'snapshot',ctx)
    if not hasattr(owner,'extra_queries'):
        owner.extra_queries={}
    if name not in owner.extra_queries:
        with database.transaction() as cur:
            rows=_query(cur,name,ctx.data['content'])
        info={'read_at':datetime.now(timezone.utc).isoformat(),'hash':digest(rows[:MAX_ROWS]),
              'source_limited':len(rows)>MAX_ROWS}
        owner.extra_queries[name]=(rows[:MAX_ROWS],info)
        if hasattr(owner,'versions'):
            owner.versions[name]=info
    rows,info=owner.extra_queries[name]
    offset=query['offset']
    page=rows[offset:offset+query['limit']]
    selected=data.fit(page,max(0,getattr(ctx,'output_budget',data.MAX_DATA_BYTES)-650))
    end=offset+len(selected)
    return {**info,'rows':selected,'total':len(rows),'offset':offset,'returned':len(selected),
            'has_more':end<len(rows),'next_offset':end if end<len(rows) else None,
            'byte_limited':len(selected)<len(page),'currency':ctx.data['content']['identity']['currency'],
            'status':'budget_exceeded' if page and not selected else 'partial' if end<len(rows) or info['source_limited']
                     else 'provided' if rows else 'empty'}
