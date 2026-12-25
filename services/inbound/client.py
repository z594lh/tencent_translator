"""入库只读接口。一次取齐所有分页，任何一页失败都不交付半份结果。"""
import time
from urllib.parse import quote

import requests

ROOT = '/inbound/fba/2024-03-20/inboundPlans'
INACTIVE = {'CANCELLED', 'ABANDONED', 'DELETED'}


class InboundAPI:
    def __init__(self, client):
        self.client = client
        self.stage = '计划列表'
        self.next_call = 0

    def get(self, path, **params):
        for attempt in range(4):
            time.sleep(max(0, self.next_call - time.monotonic()))
            self.next_call = time.monotonic() + 0.51
            try:
                data = self.client._request('GET', ROOT + path, params=params)
                if not isinstance(data, dict) or data.get('errors'):
                    raise ValueError('响应不完整')
                return data
            except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as exc:
                response = exc.response
                if attempt == 3 or (response is not None and response.status_code not in (429, 500, 502, 503, 504)):
                    raise
                delay = response.headers.get('Retry-After', '') if response is not None else ''
                time.sleep(min(60, int(delay)) if delay.isdigit() else 2 ** attempt)

    def pages(self, path, field, **params):
        result, seen = [], set()
        while True:
            data = self.get(path, pageSize=20 if not path else 100, **params)
            if not isinstance(data.get(field), list):
                raise ValueError('分页内容缺失')
            result.extend(data[field])
            token = (data.get('pagination') or {}).get('nextToken')
            if not token:
                return result
            if token in seen:
                raise ValueError('分页令牌重复')
            seen.add(token)
            params['paginationToken'] = token

    def plans(self):
        self.stage = '计划列表'
        result = {}
        for status in ('ACTIVE', 'SHIPPED', 'VOIDED'):
            for plan in self.pages('', 'inboundPlans', status=status):
                if self.client.marketplace_id in plan['marketplaceIds']:
                    result[plan['inboundPlanId']] = plan
        return result

    def snapshot(self, plan_id):
        base = '/' + quote(plan_id, safe='')
        self.stage = '计划详情'
        plan = self.get(base)
        if plan['inboundPlanId'] != plan_id or self.client.marketplace_id not in plan['marketplaceIds']:
            raise ValueError('计划或站点不匹配')
        voided = plan['status'] == 'VOIDED'
        self.stage = '计划商品'
        items = self.pages(base + '/items', 'items')
        if not items and plan.get('shipments') and not voided:
            raise ValueError('已有货件但计划商品为空')
        shipments, boxes = [], []
        for ref in plan.get('shipments', []):
            sid = ref['shipmentId']
            path = base + '/shipments/' + quote(sid, safe='')
            self.stage = f'货件详情 {sid}'
            try:
                detail = self.get(path)
            except requests.HTTPError as exc:
                if getattr(exc.response, 'status_code', None) == 404 and (voided or ref.get('status') in INACTIVE):
                    shipments.append((ref, [], []))
                    continue
                raise
            if detail['shipmentId'] != sid:
                raise ValueError('货件不匹配')
            detail['status'] = ref.get('status') or detail['status']
            historical = voided or detail['status'] in INACTIVE
            self.stage = f'货件商品 {sid}'
            allocated, packed = [], []
            try:
                allocated = self.pages(path + '/items', 'items')
                if not allocated and not historical:
                    raise ValueError('货件商品为空')
                self.stage = f'货件装箱 {sid}'
                packed = self.pages(path + '/boxes', 'boxes')
            except requests.HTTPError as exc:
                if not historical or getattr(exc.response, 'status_code', None) != 404:
                    raise
            shipments.append((detail, allocated, packed))
        if not shipments and not voided:
            self.stage = '计划装箱'
            boxes = self.pages(base + '/boxes', 'boxes')
            if not items and (boxes or plan['status'] != 'ACTIVE'):
                raise ValueError('计划商品为空，请核对装箱和计划状态')
        return plan, items, shipments, boxes
