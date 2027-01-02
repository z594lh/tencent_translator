"""进程内通知。所有业务入口共用同一份明确的事件映射。"""
from services.incident_center import report
from . import handlers


_HANDLERS = {
    'order_new': handlers.on_order_new,
    'order_cancelled': handlers.on_order_cancelled,
    'inventory_stock_changed': handlers.on_inventory_stock_changed,
    'inventory_turnover_warning': handlers.on_inventory_turnover_warning,
}


def listener_count(event=None):
    if event is None:
        return len(_HANDLERS)
    return int(callable(_HANDLERS.get(event)))


def fire(event, *, shop_id, market, scope, **data):
    """业务提交后调用。发送结果未知时留给人工核对，不自动重发。"""
    handler = _HANDLERS.get(event)
    error = None
    if not callable(handler):
        reason, title = 'handler_missing', '企业微信通知缺少处理器'
    else:
        try:
            if event in ('order_new', 'inventory_stock_changed'):
                data['shop_id'] = shop_id
            if handler(**data) is True:
                return
            reason, title = 'delivery_unconfirmed', '企业微信通知发送未确认'
        except Exception as exc:
            error = exc
            reason, title = 'handler_failed', '企业微信通知处理失败'

    # 只传事件标识及排查所需的业务编号，不传消息、买家信息和平台响应。
    ref = data.get('order_id') or data.get('sku') or data.get('period')
    report('notifications', reason, title, shop_id=shop_id, market=market, scope=scope,
           feature=event, ref=ref, stage=event, error=error, order_id=data.get('order_id'),
           sku=data.get('sku'), asin=data.get('asin'), day=data.get('period'))
