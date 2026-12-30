"""定时同步只负责选店、策略及进程结果，不重复实现订单读写。"""
from core.database import transaction
from services.amazon_finance.accounts import accounts
from services.incident_center import report
from .sync import synchronize


def run(mode):
    with transaction() as cur:
        shops = list(accounts(cur))
    success = True
    for sid,_,account in shops:
        if not account:
            report('orders','account','订单同步账户绑定或站点配置异常',shop_id=sid)
            print(f'[Orders] 店铺 {sid} 账户配置异常')
            success = False
            continue
        result = synchronize(account,mode)
        print(f"[Orders] 店铺 {sid} {mode} {result['state']} 获取 {result['total_fetched']} "
              f"更新 {result['synced_count']} 失败 {result['failed']}")
        if result['state'] in ('partial','failed'):
            success = False
    return 0 if success else 1
