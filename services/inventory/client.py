"""SP-API 库存读取，完整翻页之后才允许发布。"""
import json
import time
from datetime import datetime, timezone

import requests
from services.shops.clients import get_sp_api_client


class InventoryError(RuntimeError):
    pass


def instant(value):
    if not isinstance(value, str):
        raise ValueError('时间格式错误')
    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if not dt.tzinfo:
        raise ValueError('时间必须包含时区')
    return dt.astimezone(timezone.utc).replace(tzinfo=None, microsecond=0)


def validate(skus, start):
    if skus is not None:
        if (not isinstance(skus, list) or not 1 <= len(skus) <= 50 or
                any(not isinstance(s, str) or not s.strip() or s != s.strip() or len(s)>100 or ',' in s for s in skus)):
            raise ValueError('请指定 1 至 50 个有效 SKU')
        if start is not None:
            raise ValueError('SKU 和增量时间不能同时指定')
        return 'sku'
    if start is not None:
        instant(start)
        return 'changes'
    return 'full'


def quantity(source, key, default=0):
    n = source.get(key, default)
    if type(n) is not int or not 0 <= n <= 2147483647:
        raise InventoryError('库存数量无效或缺少关键数量')
    return n


def normalize(item):
    d = item.get('inventoryDetails')
    if not isinstance(d, dict) or any(not isinstance(item.get(k), str) or not item[k].strip()
                                      for k in ('sellerSku','asin','fnSku')):
        raise InventoryError('库存身份或明细缺失')
    # MySQL 5.7 和 MariaDB 的 utf8mb4_bin 唯一键会忽略尾部空格，不能让两条记录覆盖同一行。
    if any(item[k]!=item[k].strip() or len(item[k])>size for k,size in
           (('sellerSku',100),('asin',20),('fnSku',20))):
        raise InventoryError('库存标识含首尾空格或超过字段长度，保留上次库存')
    r = d.get('reservedQuantity', {})
    bad = d.get('unfulfillableQuantity', {})
    research = d.get('researchingQuantity', {})
    future = d.get('futureSupplyQuantity', {})
    row = dict(seller_sku=item['sellerSku'], asin=item['asin'], fn_sku=item['fnSku'],
               condition_status=item.get('condition'), product_name=item.get('productName'),
               last_updated_time=instant(item['lastUpdatedTime']) if item.get('lastUpdatedTime') else None,
               stores=json.dumps(item.get('stores', [])), total_quantity=quantity(item,'totalQuantity',None),
               fulfillable_quantity=quantity(d,'fulfillableQuantity',None),
               inbound_working_quantity=quantity(d,'inboundWorkingQuantity'),
               inbound_shipped_quantity=quantity(d,'inboundShippedQuantity'),
               inbound_receiving_quantity=quantity(d,'inboundReceivingQuantity'),
               reserved_total=quantity(r,'totalReservedQuantity'),
               reserved_pending_customer_order=quantity(r,'pendingCustomerOrderQuantity'),
               reserved_pending_transshipment=quantity(r,'pendingTransshipmentQuantity'),
               reserved_fc_processing=quantity(r,'fcProcessingQuantity'),
               researching_total=quantity(research,'totalResearchingQuantity'),
               researching_breakdown=json.dumps(research.get('researchingQuantityBreakdown',[])),
               unfulfillable_total=quantity(bad,'totalUnfulfillableQuantity'),
               future_supply_reserved=quantity(future,'reservedFutureSupplyQuantity'),
               future_supply_buyable=quantity(future,'futureSupplyBuyableQuantity'))
    for key in ('customer_damaged','warehouse_damaged','distributor_damaged','carrier_damaged','defective','expired'):
        row['unfulfillable_'+key] = quantity(bad,key.replace('_d','D')+'Quantity')
    # 有非零明细但平台未提供小计时不能默认为零，否则会漏报实物并误判为历史商品。
    for prefix in ('reserved_','unfulfillable_'):
        if not row[prefix+'total'] and any(v for k,v in row.items() if k.startswith(prefix)):
            raise InventoryError('库存小计缺失或与非零明细冲突，保留上次库存')
    if not row['researching_total'] and any(quantity(v,'quantity') for v in research.get('researchingQuantityBreakdown',[])):
        raise InventoryError('调查中小计缺失或与非零明细冲突，保留上次库存')
    return row


def fetch(client, params):
    for attempt in range(4):
        try:
            return client.get_inventory_summaries(**params)
        except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as e:
            code = e.response.status_code if e.response is not None else None
            if attempt == 3 or (code and code not in (408,429,500,502,503,504)):
                raise InventoryError(f'亚马逊库存请求失败（{code or "网络超时"}）') from e
            time.sleep(2**attempt)


def read(a, skus, start):
    client = get_sp_api_client(shop_id=a.id)
    if (client.marketplace_id, client.seller_id, client.region, client.credential_group_id) != (
            a.market, a.seller, a.region, a.credential):
        raise InventoryError('库存客户端店铺绑定不一致')
    token, tokens, rows = None, set(), {}
    while True:
        page = fetch(client, dict(details=True,seller_skus=skus,start_date_time=start,next_token=token))
        payload = page.get('payload') or {}
        items = payload.get('inventorySummaries')
        scope = payload.get('granularity') or {}
        if (page.get('errors') or not isinstance(items,list) or scope.get('granularityId') != a.market
                or scope.get('granularityType') != 'Marketplace'):
            raise InventoryError('库存响应不完整或站点不一致')
        for item in items:
            row = normalize(item)
            sku = row['seller_sku']
            if sku in rows or (skus and sku not in skus):
                raise InventoryError('库存 SKU 重复或超出请求范围，需核对 FNSKU 和商品状态')
            rows[sku] = row
        pagination = page.get('pagination')
        if pagination is not None and not isinstance(pagination, dict):
            raise InventoryError('库存分页格式异常')
        token = (pagination or {}).get('nextToken')
        if token is None or token == '':
            if payload.get('nextToken'):
                raise InventoryError('分页格式异常')
            if skus and set(skus) != rows.keys():
                raise InventoryError('指定的 SKU 未全部返回，保留上次库存')
            return rows, len(tokens)+1
        if not isinstance(token,str) or token in tokens or len(tokens)>=10000:
            raise InventoryError('库存分页标识异常')
        tokens.add(token)
        time.sleep(0.55)
