"""只读采集亚马逊活动及完整报价，失败不发布残缺版本，不自动重放写操作。"""
import random
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import quote

from requests.exceptions import HTTPError

ROOT = '/promotions/2025-12-01/promotions'


def _retry_throttled(request, pause, interval):
    """只对被限流的只读请求重试，保留同一页游标与正常请求间隔。"""
    for attempt in range(3):
        try:
            return request()
        except HTTPError as error:
            response = error.response
            if response is None or response.status_code != 429 or attempt == 2:
                raise
            value = response.headers.get('Retry-After', '').strip()
            retry_after = 0
            if value.isascii() and value.isdecimal():
                if len(value) >= 10:
                    raise
                retry_after = int(value)
            elif value:
                try:
                    retry_at = parsedate_to_datetime(value)
                    retry_after = (retry_at.astimezone(timezone.utc) - datetime.now(timezone.utc)).total_seconds()
                except (ValueError, TypeError, OverflowError):
                    pass
            if retry_after > 60:
                raise
            pause(max(retry_after, interval * 2 ** attempt + random.uniform(0, 1)))


def token(page):
    pagination = page.get('pagination')
    if pagination is None:
        return None
    value = pagination.get('nextToken')
    if not isinstance(value, str) or not value:
        raise ValueError('invalid_promotion_pagination')
    return value


def collect(client, market, *, pause=time.sleep):
    """0.1次/秒串行读取；空页仍按游标续取，重复/遗漏/未知版本明确失败。"""
    last = None

    def get(path, params):
        nonlocal last
        if last is not None:
            pause(max(0, 10.1 - (time.monotonic() - last)))
        result = _retry_throttled(lambda: client._request('GET', path, params=params), pause, 10.1)
        last = time.monotonic()
        if not isinstance(result, dict) or result.get('errors'):
            raise ValueError('invalid_promotion_response')
        return result

    summaries = {}; seen = set(); next_page = None; total = None
    while True:
        params = {'marketplaceIds':market, 'statuses':'RUNNING,UPCOMING', 'limit':100}
        if next_page:
            params['paginationToken'] = next_page
        page = get(ROOT, params)
        if not isinstance(page.get('promotions'), list) or type(page.get('totalResults')) is not int:
            raise ValueError('incomplete_promotion_search')
        if total is not None and page['totalResults'] != total:
            raise ValueError('promotion_search_changed')
        total = page['totalResults']
        for row in page['promotions']:
            key = row.get('promotionId')
            if not key or key in summaries:
                raise ValueError('duplicate_promotion_search')
            summaries[key] = row
        next_page = token(page)
        if not next_page:
            break
        if next_page in seen:
            raise ValueError('promotion_cursor_cycle')
        seen.add(next_page)
    if len(summaries) != total:
        raise ValueError('promotion_search_omitted_records')

    rows = []
    for key in summaries:
        path = ROOT + '/' + quote(key, safe='')
        row = get(path, {'includedData':'SELECTION,CUSTOMER_SEGMENTS,ISSUES'})
        if row.get('promotionId') != key or row.get('marketplaceId') != market:
            raise ValueError('promotion_identity_mismatch')
        selection = row.get('selection') or {}
        if selection.get('type') == 'ITEMS':
            details = selection.get('selectionDetails')
            if not isinstance(details, dict) or not isinstance(details.get('items'), list):
                raise ValueError('promotion_selection_missing')
            items = list(details['items']); seen = set(); next_page = token(details)
            while next_page:
                if next_page in seen or not selection.get('selectionId') or not selection.get('revisionId'):
                    raise ValueError('promotion_selection_cursor_invalid')
                seen.add(next_page)
                page = get(path + '/selections/' + quote(selection['selectionId'], safe=''),
                    {'revisionId':selection['revisionId'], 'paginationToken':next_page, 'limit':100, 'includedData':'ISSUES'})
                part = page.get('selection') or {}
                if any(part.get(k) != selection.get(k) for k in ('selectionId','revisionId','type')):
                    raise ValueError('promotion_selection_revision_changed')
                extra = part.get('selectionDetails') or {}
                if not isinstance(extra.get('items'), list):
                    raise ValueError('promotion_selection_missing')
                items.extend(extra['items'])
                details.setdefault('issues', []).extend(extra.get('issues') or [])
                next_page = token(extra)
            details['items'] = items
            details.pop('pagination', None)
        rows.append(row)
    return rows


def collect_products(client, market, *, pause=time.sleep):
    """直接读取Listing完整属性排期，避免将扁平报价的父级日期当成促销排期。"""
    rows = []; seen = set(); next_page = None; total = None
    while True:
        response = _retry_throttled(
            lambda: client.get_listings_items(included_data=['summaries','attributes'], page_size=20, next_token=next_page),
            pause, 3.0)
        if not isinstance(response.get('items'), list):
            raise ValueError('incomplete_listing_prices')
        count = response.get('numberOfResults')
        if type(count) is not int or (total is not None and count != total):
            raise ValueError('listing_price_count_changed')
        total = count
        for item in response['items']:
            sku = item.get('sku')
            summary = [r for r in item.get('summaries', []) if r.get('marketplaceId') == market]
            if len(summary) != 1 or not sku or sku in {r['sku'] for r in rows}:
                raise ValueError('listing_price_identity_mismatch')
            offers = (item.get('attributes') or {}).get('purchasable_offer', [])
            rows.append({'sku':sku, 'asin':summary[0].get('asin'),
                         'offers':[r for r in offers if r.get('marketplace_id', market) == market]})
        next_page = (response.get('pagination') or {}).get('nextToken')
        if not next_page:
            break
        if next_page in seen:
            raise ValueError('listing_price_cursor_cycle')
        seen.add(next_page)
        pause(.3)
    if len(rows) != total:
        raise ValueError('listing_price_omitted_records')
    return rows
