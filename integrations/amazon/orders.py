"""Orders 2026-01-01 只读客户端。仅重试幂等读取，长限流交由下一轮处理。"""
import time
from urllib.parse import quote
import requests

PATH = '/orders/2026-01-01/orders'
INCLUDE = 'PROCEEDS,PROMOTION,FULFILLMENT,CANCELLATION,PAYMENT'


def _read(client, path, params):
    for attempt in range(3):
        try:
            result = client._request('GET',path,params=params)
            if not isinstance(result,dict) or result.get('errors'):
                raise ValueError('订单响应异常')
            return result
        except (requests.ConnectionError,requests.Timeout,requests.HTTPError) as exc:
            response = exc.response
            delay = 2 ** attempt
            if response is not None:
                if response.status_code not in (429,500,502,503,504):
                    raise
                retry = response.headers.get('Retry-After')
                if retry and not retry.isdigit():
                    raise
                delay = max(delay,int(retry or 0))
            if attempt == 2 or delay > 8:
                raise
            time.sleep(delay)


def search(client, start, end, *, created=False, statuses=None):
    field = 'created' if created else 'lastUpdated'
    params = {'marketplaceIds':client.marketplace_id,'includedData':INCLUDE,'maxResultsPerPage':100,
              field+'After':start.isoformat(timespec='seconds')+'Z',
              field+'Before':end.isoformat(timespec='seconds')+'Z'}
    if statuses:
        params['fulfillmentStatuses'] = ','.join(statuses)
    seen = set()
    while True:
        result = _read(client,PATH,params.copy())
        page = result.get('orders')
        if not isinstance(page,list) or len(page)>100:
            raise ValueError('订单响应缺少完整分页')
        pagination = result.get('pagination',{})
        if not isinstance(pagination,dict):
            raise ValueError('订单分页异常')
        token = pagination.get('nextToken')
        if token is not None and (not isinstance(token,str) or not token or token in seen):
            raise ValueError('订单游标异常')
        yield page
        if not token:
            return
        seen.add(token)
        params['paginationToken'] = token


def fetch(client, oid):
    result = _read(client,PATH+'/'+quote(oid,safe=''),{'includedData':INCLUDE})
    order = result.get('order')
    if not isinstance(order,dict) or order.get('orderId')!=oid:
        raise ValueError('订单标识不一致')
    return order
