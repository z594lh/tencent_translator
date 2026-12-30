"""只分发已提交的新增、取消变化，重叠扫描不会再次发送。"""
from services.business_reports.calendar import ORDER_STORAGE
from services.notifications.events import fire


def dispatch(events):
    for new, order, lines in events:
        args = dict(shop_id=order['shop_id'],order_id=order['amazon_order_id'],
                    buyer_name=order.get('buyer_name') or '')
        if new:
            fire('order_new',**args,order_status=order['order_status'],
                 purchase_date=order['purchase_date'].replace(tzinfo=ORDER_STORAGE).isoformat(),
                 item_count=sum(i['quantity_ordered'] for i in lines))
        else:
            fire('order_cancelled',**args)
