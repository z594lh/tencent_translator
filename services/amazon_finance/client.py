"""仅允许读取财务交易、结算组以及已由平台生成的报告。"""
import gzip
import io
import time
from datetime import timedelta
from urllib.parse import urlsplit

import requests
from services.shops.repository import get_shop_by_id
from services.shops.clients import get_sp_api_client

REPORT_TYPE = 'GET_V2_SETTLEMENT_REPORT_DATA_FLAT_FILE_V2'


def iso(dt):
    return dt.strftime('%Y-%m-%dT%H:%M:%SZ')


def retry(call):
    for attempt in range(4):
        try:
            return call()
        except requests.RequestException as exc:
            status = getattr(exc.response, 'status_code', None)
            if attempt == 3 or (status and status not in (408,429,500,502,503,504)):
                raise
            time.sleep(62 if status == 429 else 3 * 2**attempt)


class FinanceClient:
    def __init__(self, account):
        self.client = get_sp_api_client(account.id)
        # 批量同步时，排在后面的店铺可能刚刚换绑凭证，禁止沿用上一个身份的进度。
        current = get_shop_by_id(account.id)
        if (not current or current['credential_group_id'] != account.credential or
                (self.client.marketplace_id,self.client.region,self.client.seller_id) !=
                (account.market,account.region,account.seller)):
            raise ValueError('店铺账号已改变')
        self.last = {}

    def pages(self, path, params, field, interval, token='nextToken', reports=False):
        seen = set()
        while True:
            time.sleep(max(0, self.last.get(path,0) + interval - time.monotonic()))
            self.last[path] = time.monotonic()
            response = retry(lambda: self.client._request('GET',path,params=params))
            payload = response if reports else response['payload']
            if response.get('errors') or not isinstance(payload.get(field),list):
                raise ValueError('分页响应不完整')
            yield from payload[field]
            value = payload.get(token)
            if not value:
                break
            if value in seen:
                raise ValueError('分页标识重复')
            seen.add(value)
            params = {token:value} if reports else {**params,token:value}

    def transactions(self,start,end,order_id=None):
        # 美国站带 marketplaceId 会丢失自配送，必须在本地逐条核对卖家和站点。
        params = {'postedAfter':iso(start),'postedBefore':iso(end)}
        if order_id:
            params.update(relatedIdentifierName='ORDER_ID',relatedIdentifierValue=order_id)
        return self.pages('/finances/2024-06-19/transactions',
            params,'transactions',2.1)

    def groups(self,start,end):
        while start < end:
            stop = min(start + timedelta(days=170), end)
            yield from self.pages('/finances/v0/financialEventGroups',
                {'MaxResultsPerPage':100,'FinancialEventGroupStartedAfter':iso(start),
                 'FinancialEventGroupStartedBefore':iso(stop)},'FinancialEventGroupList',2.1,'NextToken')
            start = stop

    def reports(self,market):
        return self.pages('/reports/2021-06-30/reports',
            {'reportTypes':REPORT_TYPE,'processingStatuses':'DONE','marketplaceIds':market,'pageSize':100},
            'reports',1, reports=True)

    def document(self,doc):
        info = retry(lambda:self.client.get_report_document(doc))
        url = info['url']
        if urlsplit(url).scheme != 'https':
            raise ValueError('报告下载地址无效')
        def download():
            with requests.get(url,timeout=(10,90),stream=True,proxies=self.client.proxies) as response:
                response.raise_for_status()
                body = io.BytesIO()
                for part in response.iter_content(65536):
                    body.write(part)
                    if body.tell() > 64*1024*1024:
                        raise ValueError('报告过大')
                return body.getvalue()
        data = retry(download)
        if data.startswith(b'\x1f\x8b'):
            data = gzip.GzipFile(fileobj=io.BytesIO(data)).read(128*1024*1024+1)
            if len(data)>128*1024*1024:
                raise ValueError('解压报告过大')
        return data.decode('utf-8-sig')
