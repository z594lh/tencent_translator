"""利润售价公开服务：当前报价、订单日汇总、只读平台采集。"""
import json
import re
from datetime import datetime, timezone
from decimal import Decimal

from services.fee_parser import extract_fees_from_items
from services.mysql_service import get_db_connection
from . import repository as repo
from .resolver import resolve, money, instant


class PriceUnavailable(ValueError):
    """不将未知价格当0写入财务报表；原因码可追溯到审计记录。"""


def current(cur, shop_id, market, sku, asin=None, *, at=None, audience='ALL', quantity=1):
    at = instant(at) if at is not None else datetime.now(timezone.utc)
    if at is None:
        return repo.missing(quantity, 'USD', 'invalid_quote_time')
    account = repo.scope(cur, shop_id, market)
    row, error = repo.snapshot(cur, account, at)
    if error:
        return repo.missing(quantity, 'USD', error, row)
    if asin is None:
        matches = [p for p in row['payload']['products'] if p['sku'] == sku]
        asin = matches[0]['asin'] if len(matches) == 1 else ''
    result = resolve(payload=row['payload'], sku=sku, asin=asin, at=at, audience=audience,
                     quantity=quantity, snapshot_id=row['id'])
    result['evidence']['captured_at'] = row['captured_at']
    return result


def _json(value, default):
    return json.loads(value) if isinstance(value, str) else value or default


def shipments(rows):
    """按发货标识去重状态版本，保留同订单的多次发货，不按订单MAX丢弃明细。"""
    groups = {}; ranks = {'RELEASED':3, 'DEFERRED_RELEASED':2, 'DEFERRED':1}
    for row in rows:
        raw = _json(row['raw_json'], {})
        identifiers = {r.get('relatedIdentifierName'):r.get('relatedIdentifierValue') for r in raw.get('relatedIdentifiers', [])}
        key = identifiers.get('SHIPMENT_ID') or identifiers.get('OBFUSCATED_SHIPMENT_ID')
        if not key:
            same = [r for r in rows if r['amazon_order_id'] == row['amazon_order_id']]
            if len(same) > 1:
                raise PriceUnavailable('financial_shipment_identity_missing')
            key = row['transaction_id']
        key = (row['amazon_order_id'], key)
        if row['transaction_status'] not in ranks:
            raise PriceUnavailable('financial_status_unknown')
        previous = groups.get(key)
        rank = ranks[row['transaction_status']]
        if previous and ranks[previous['transaction_status']] == rank and previous['items_json'] != row['items_json']:
            raise PriceUnavailable('financial_same_version_conflict')
        if previous is None or ranks[previous['transaction_status']] < rank:
            groups[key] = row
    return list(groups.values())


def _free_fba_replacement(line):
    """用不同的原订单号佐证补发，旧布尔标记单独成立时不能认定免费。"""
    original = line.get('replaced_order_id') or ''
    return (line.get('is_replacement_order') == 1 and line.get('fulfillment_channel') == 'AFN'
            and bool(re.fullmatch(r'\d{3}-\d{7}-\d{7}', original)) and original != line['amazon_order_id']
            and line.get('order_total_amount') in (None, 0) and line['item_price_amount'] in (None, 0)
            and line['promotion_discount_amount'] in (None, 0))


def assemble(lines, finance_rows, estimate):
    """纯组装：按订单行/SKU匹配实际金额，部分发货仅补剩余数量，不复制ASIN收入。"""
    results = []; matched_qty = {}; fees = {}; financial_qty = {}; financial_sales = {}; unfinished = {}
    financial_free_replacements = {}
    for frow in shipments(finance_rows):
        for index, item in enumerate(_json(frow['items_json'], [])):
            contexts = [x for x in item.get('contexts', []) if x.get('contextType') == 'ProductContext']
            if len(contexts) != 1:
                raise PriceUnavailable('financial_product_context_ambiguous')
            ctx = contexts[0]; sku = ctx.get('sku'); qty = ctx.get('quantityShipped')
            if type(qty) is not int or qty <= 0:
                raise PriceUnavailable('financial_quantity_invalid')
            ids = {r.get('itemRelatedIdentifierName'):r.get('itemRelatedIdentifierValue') for r in item.get('relatedIdentifiers', [])}
            item_id = ids.get('ORDER_ITEM_ID')
            candidates = [r for r in lines if r['amazon_order_id'] == frow['amazon_order_id'] and r['seller_sku'] == sku
                          and (not ctx.get('asin') or ctx['asin'] == r['asin']) and (not item_id or item_id == r['order_item_id'])]
            if len(candidates) != 1:
                raise PriceUnavailable('financial_order_line_ambiguous')
            line = candidates[0]; identity = line['id']
            matched_qty[identity] = matched_qty.get(identity, 0) + qty
            replacement = _free_fba_replacement(line)
            result = resolve(financial=item, quantity=qty, currency='USD', free_fba_replacement=replacement)
            if replacement and result['line_amount'] == 0:
                financial_free_replacements[sku] = financial_free_replacements.get(sku, 0) + qty
            if result['source'] == 'fba_replacement_financial':
                result['evidence']['financial_item_total'] = item['totalAmount']
            result['evidence'].update(transaction_id=frow['transaction_id'], transaction_status=frow['transaction_status'], item_index=index)
            results.append((line, result, line['order_item_id']))
            financial_qty[sku] = financial_qty.get(sku, 0) + qty
            if result['line_amount'] is not None:
                financial_sales[sku] = financial_sales.get(sku, Decimal(0)) + result['line_amount']
            # 成本仍使用原有FBA/佣金解析，不引入新的费用算法。
            _, fba, commission = extract_fees_from_items([item])
            entry = fees.setdefault(sku, {'fba':Decimal(0), 'commission':Decimal(0)})
            entry['fba'] += Decimal(str(fba)); entry['commission'] += Decimal(str(commission))

    for line in lines:
        qty = max(line['quantity_ordered'] or 0, line['quantity_shipped'] or 0)
        remaining = qty - matched_qty.get(line['id'], 0)
        if qty <= 0 or remaining < 0:
            raise PriceUnavailable('order_financial_quantity_mismatch')
        if not remaining:
            continue
        replacement = _free_fba_replacement(line)
        if line['item_price_amount'] is not None:
            result = resolve(quantity=qty, order_amount=line['item_price_amount'], order_discount=line['promotion_discount_amount'])
            if line['item_price_currency_code'] != 'USD' or (line['promotion_discount_amount'] and line['promotion_discount_currency_code'] != 'USD'):
                result = repo.missing(qty, 'USD', 'order_currency_mismatch')
            if remaining != qty and result['line_amount'] is not None:
                result['line_amount'] = money(result['line_amount'] * remaining / qty)
                result['quantity'] = remaining
                result['unit_price'] = result['line_amount'] / remaining
                # 订单仅有整行总额，剩余包裹按单件均值暂估，不能标成已确认发货金额。
                result['status'] = 'estimated'
                result['reason_codes'].append('partial_shipment_order_unit_estimate')
            result['evidence'].update(order_amount=line['item_price_amount'], order_discount=line['promotion_discount_amount'], ordered_quantity=qty)
        elif replacement:
            result = resolve(quantity=remaining, free_fba_replacement=True)
        else:
            result = estimate(line, remaining)
        results.append((line, result, line['order_item_id']))
        entry = unfinished.setdefault(line['seller_sku'], {'qty':0, 'fee_estimate_qty':0, 'sales':Decimal(0)})
        entry['qty'] += remaining
        if not (replacement and result['line_amount'] == 0):
            entry['fee_estimate_qty'] += remaining
        if result['line_amount'] is not None:
            entry['sales'] += result['line_amount']

    return {'results':results, 'financial_qty':financial_qty, 'financial_sales':financial_sales,
            'financial_free_replacements':financial_free_replacements,
            'fees':fees, 'unfinished':unfinished, 'order_count':len({r['amazon_order_id'] for r in lines})}


def day_data(shop_id, day):
    """先冻结并提交取价审计，再交给各报表复用；缺价仅留证据，不写虚假零利润。"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            account = repo.scope(cur, shop_id)
            if account[1] != 'ATVPDKIKX0DER':
                raise PriceUnavailable('report_currency_not_supported')
            cur.execute('''SELECT oi.id,oi.amazon_order_id,oi.order_item_id,oi.seller_sku,oi.asin,
                oi.quantity_ordered,oi.quantity_shipped,oi.item_price_amount,oi.item_price_currency_code,
                oi.promotion_discount_amount,oi.promotion_discount_currency_code, o.purchase_date,o.is_business_order,
                o.is_replacement_order,o.replaced_order_id,o.fulfillment_channel,o.order_total_amount
                FROM amazon_orders o JOIN amazon_order_items oi ON o.shop_id=oi.shop_id AND o.amazon_order_id=oi.amazon_order_id
                WHERE o.shop_id=%s AND DATE(o.purchase_date)=%s AND o.marketplace_id=%s AND oi.marketplace_id=%s
                AND o.order_status NOT IN ('Canceled','PendingAvailability')''', (shop_id, day, account[1], account[1]))
            lines = list(cur.fetchall())
            cur.execute('''SELECT COUNT(*) AS expected FROM amazon_orders WHERE shop_id=%s AND DATE(purchase_date)=%s
                AND order_status NOT IN ('Canceled','PendingAvailability')''', (shop_id, day))
            if cur.fetchone()['expected'] != len({r['amazon_order_id'] for r in lines}):
                raise PriceUnavailable('order_items_incomplete_or_scope_mismatch')
            cur.execute('''SELECT f.transaction_id,f.amazon_order_id,f.transaction_status,f.items_json,f.raw_json
                FROM amazon_order_finances f JOIN amazon_orders o ON o.shop_id=f.shop_id
                AND o.amazon_order_id=f.amazon_order_id COLLATE utf8mb4_unicode_ci
                WHERE o.shop_id=%s AND DATE(o.purchase_date)=%s AND f.marketplace_id=%s
                AND o.order_status NOT IN ('Canceled','PendingAvailability') AND f.transaction_type='Shipment' ''', (shop_id, day, account[1]))
            finance = list(cur.fetchall())
            cache = {}
            first_ready = None
            first_ready_loaded = False

            def estimate(line, qty):
                nonlocal first_ready, first_ready_loaded
                at = line['purchase_date'].replace(tzinfo=repo.BUSINESS_ZONE).astimezone(timezone.utc)
                if at not in cache:
                    cache[at] = repo.snapshot(cur, account, at)
                row, error = cache[at]
                if error == 'price_snapshot_unavailable':
                    if not first_ready_loaded:
                        first_ready = repo.first_ready_snapshot(cur, account)
                        first_ready_loaded = True
                    if first_ready:
                        row, error = first_ready, None
                if error:
                    return repo.missing(qty, 'USD', error, row)
                later_snapshot = row['captured_at'].replace(tzinfo=timezone.utc) > at
                result = resolve(payload=row['payload'], sku=line['seller_sku'], asin=line['asin'], at=at,
                    quantity=qty, audience='B2B' if line['is_business_order'] else 'ALL', snapshot_id=row['id'],
                    retrospective=later_snapshot)
                result['evidence']['captured_at'] = row['captured_at']
                if later_snapshot:
                    result['reason_codes'].append('later_snapshot_estimate')
                return result

            data = assemble(lines, finance, estimate)
            errors = []
            for line, result, identifier in data['results']:
                result['evidence'].update(ordered_at=line['purchase_date'].replace(tzinfo=repo.BUSINESS_ZONE).isoformat(),
                    asin=line['asin'], audience='B2B' if line['is_business_order'] else 'ALL')
                if result['source'] in ('fba_replacement_financial', 'fba_replacement_order'):
                    result['evidence'].update(is_replacement_order=line['is_replacement_order'],
                        has_distinct_original_order=True, fulfillment_channel=line['fulfillment_channel'],
                        order_total_amount=line['order_total_amount'])
                repo.audit(cur, account, line['amazon_order_id'], identifier, line['seller_sku'], day, result)
                if result['status'] == 'unavailable':
                    errors.append(line['seller_sku'] + ':' + ','.join(result['reason_codes']))
        conn.commit()
        if errors:
            raise PriceUnavailable(';'.join(errors[:10]))
        return data
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def sync(shop_id):
    """无平台写入。账户锁防重，网络采集期间不持有业务写事务。"""
    from services.shop_service import get_sp_api_client, get_shop_by_id
    from .promotions import collect, collect_products
    conn = get_db_connection(); locked = False; account = None
    lock = 'selling_price_sync:' + str(shop_id)
    try:
        with conn.cursor() as cur:
            account = repo.scope(cur, shop_id)
            cur.execute('SELECT GET_LOCK(%s,0) AS acquired', (lock,))
            locked = cur.fetchone()['acquired'] == 1
        conn.rollback()
        if not locked:
            return {'status':'busy', 'shop_id':shop_id}
        shop = get_shop_by_id(shop_id); client = get_sp_api_client(shop_id)
        if (client.region, client.marketplace_id, client.seller_id) != (account[3], account[1], shop['seller_id']):
            raise ValueError('selling_price_client_scope_mismatch')
        # 不把采集结束才得到的资料回推到采集前的订单；版本保留整个观察区间。
        started = datetime.now(timezone.utc).replace(tzinfo=None)
        promotions = collect(client, account[1])
        products = collect_products(client, account[1])
        payload = {'promotions':promotions, 'products':products, 'started_at':started.isoformat() + 'Z',
                   'completed_at':datetime.now(timezone.utc).isoformat()}
        with conn.cursor() as cur:
            if repo.scope(cur, shop_id) != account:
                raise ValueError('selling_price_account_changed')
            version = repo.save_snapshot(cur, account, payload)
        conn.commit()
        return {'status':'ready', 'shop_id':shop_id, 'snapshot_id':version, 'promotions':len(promotions), 'products':len(products)}
    except Exception as exc:
        conn.rollback()
        status = getattr(getattr(exc, 'response', None), 'status_code', None)
        code = ('http_' + str(status)) if status else type(exc).__name__
        if isinstance(exc, ValueError) and re.fullmatch(r'[a-z_]{1,100}', str(exc)):
            code = str(exc)
        if account and locked:
            with conn.cursor() as cur:
                repo.save_snapshot(cur, account, {}, 'failed', code)
            conn.commit()
        # 不将原平台异常（可能含请求内容）写进命令输出或网页。
        raise PriceUnavailable('selling_price_sync_failed:' + code) from None
    finally:
        if locked:
            with conn.cursor() as cur:
                cur.execute('SELECT RELEASE_LOCK(%s)', (lock,))
        conn.close()
