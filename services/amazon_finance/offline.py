"""离线重建不构造平台客户端、不推进 API 水位、不生成历史经营日报。"""
import json

from .ledger import import_history,prepare
from .orders.items import replace_items
from .orders.fees import refresh_rates


def rebuild_orders(cur,a):
    # 只补当前账本没有的交易，旧表不能覆盖已经更新的状态。
    cur.execute("SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='amazon_order_finances'")
    if cur.fetchone():
        saved,missing = import_history(cur,a)
        if missing:
            raise ValueError('旧账本存在无法确认店铺身份的交易')
        print(f'店铺 {a.id} 从旧表离线补入 {saved} 笔缺少的流水',flush=True)
    cur.execute('DELETE FROM amazon_finance_order_items WHERE scope_id=%s',(a.scope,))
    after = ''
    count = 0
    while True:
        cur.execute("""SELECT transaction_id,posted_at,amount,currency,kind,status,group_id,settlement_id,
            order_id,deferred_id,release_id,raw_json
            FROM amazon_finance_events WHERE scope_id=%s AND transaction_id>%s
            ORDER BY transaction_id LIMIT 200""",(a.scope,after))
        batch = cur.fetchall()
        if not batch:
            break
        data = []
        for row in batch:
            tx = json.loads(row['raw_json'])
            parsed = prepare(a,tx,'history')
            if not parsed:
                raise ValueError('原始交易与当前店铺身份不一致')
            event,_ = parsed
            if event[2:13]!=tuple(row[k] for k in ('transaction_id','posted_at','currency','amount','kind','status',
                                                    'group_id','settlement_id','order_id','deferred_id','release_id')):
                raise ValueError('原始交易与账本索引不一致')
            data.append(tx)
        replace_items(cur,a,data)
        count += len(batch)
        after = batch[-1]['transaction_id']
    refresh_rates(cur,a)
    print(f'店铺 {a.id} 离线核对 {count} 笔交易并重建订单商品与实际费率',flush=True)
