"""利润售价公开服务：当前报价、订单日汇总、只读平台采集。"""
import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from services.amazon_finance.accounts import active_account
from services.business_reports.calendar import bounds, supported
from services.amazon_finance.orders.repository import by_orders
from core.database import get_db_connection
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


def shipments(rows):
    """优先按包裹匹配，缺少包裹号时沿原交易、释放关联去重。"""
    groups = {}
    ranks = {'RELEASED':3,'DEFERRED_RELEASED':2,'DEFERRED':1}
    by_id = {row['transaction_id']:row for row in rows}
    links = {row['release']:row['transaction_id'] for row in rows if row['release']}
    for row in rows:
        if row['transaction_status'] not in ranks:
            raise PriceUnavailable('financial_status_unknown')
        items = row['items']
        if not items:
            raise PriceUnavailable('financial_items_not_projected')
        original = row['deferred'] or links.get(row['transaction_id']) or row['transaction_id']
        prior = by_id.get(original)
        key = items[0]['shipment_id']
        if prior and prior['items']:
            key = prior['items'][0]['shipment_id'] or key
        key = (row['amazon_order_id'],key or original)
        previous = groups.get(key)
        rank = ranks[row['transaction_status']]
        if previous and ranks[previous['transaction_status']]==rank and previous['items']!=items:
            raise PriceUnavailable('financial_same_version_conflict')
        if previous is None or ranks[previous['transaction_status']]<rank:
            groups[key] = row
    return list(groups.values())


def _free_fba_replacement(line):
    """用不同的原订单号佐证补发，旧布尔标记单独成立时不能认定免费。"""
    original = line.get('replaced_order_id') or ''
    return (line.get('is_replacement_order') == 1 and line.get('fulfillment_channel') == 'AFN'
            and bool(re.fullmatch(r'\d{3}-\d{7}-\d{7}', original)) and original != line['amazon_order_id']
            and line.get('order_total_amount') in (None, 0) and line['item_price_amount'] in (None, 0)
            and line['promotion_discount_amount'] in (None, 0))


def _identical_lines(candidates, items):
    """同一商品拆成多行、多包且无行号时，只有数量和金额完全等价才按固定顺序分配。"""
    if len(candidates)<2 or len(items)!=len(candidates) or any(i['order_item_id'] for i in items):
        return False
    line_keys = {(r['asin'],max(r['quantity_ordered'] or 0,r['quantity_shipped'] or 0),
                  r['item_price_amount'],r['promotion_discount_amount'],_free_fba_replacement(r))
                 for r in candidates}
    item_keys = {(i['asin'],i['quantity'],i['sales'],i['fba'],i['commission'],i['zero_replacement'])
                 for i in items}
    return (len(line_keys)==len(item_keys)==1 and items[0]['quantity']==next(iter(line_keys))[1]
            and len({r['order_item_id'] for r in candidates})==len(items))


def _remaining_price(line, qty, needed, confirmed, has_price_gap, estimate):
    """只给未确认价格的件数取价，不重复应用活动或已确认的商品金额。"""
    amount, discount = line['item_price_amount'], line['promotion_discount_amount']
    evidence = dict(order_amount=amount, order_discount=discount, ordered_quantity=qty,
                    confirmed_sales=confirmed)
    errors = []
    if amount is not None:
        order = resolve(quantity=qty, order_amount=amount, order_discount=discount)
        if line['item_price_currency_code'] != 'USD' or (discount and line['promotion_discount_currency_code'] != 'USD'):
            errors.append('order_currency_mismatch')
        elif order['line_amount'] is None:
            errors.extend(order['reason_codes'])
        elif has_price_gap and order['line_amount'] < confirmed:
            errors.append('order_net_below_confirmed_sales')
        else:
            if needed != qty:
                # 有异常包裹时只分摊未核实差额。普通未发货行沿用原单件均价口径。
                if has_price_gap:
                    order['line_amount'] -= confirmed
                    order['reason_codes'].append('remaining_order_net_estimate')
                else:
                    order['line_amount'] = money(order['line_amount'] * needed / qty)
                    order['reason_codes'].append('partial_shipment_order_unit_estimate')
                order['quantity'] = needed
                order['unit_price'] = order['line_amount'] / needed
            if has_price_gap or needed != qty:
                order['status'] = 'estimated'
            order['evidence'].update(evidence)
            return order

    result = (resolve(quantity=needed, free_fba_replacement=True)
              if _free_fba_replacement(line) else estimate(line, needed))
    result['evidence'].update(evidence)
    result['reason_codes'].extend(errors)
    if errors:
        result['reason_codes'].append('report_order_price_fallback')
    return result


def _allocate_price(base, parts):
    """同一订单行只取一次暂估总额。累计到分后作差，避免拆包舍入丢分。"""
    total = base['line_amount']
    units = 0
    allocated = Decimal(0)
    for part in parts:
        qty = part['quantity']
        units += qty
        amount = None
        if total is not None:
            subtotal = total if units == base['quantity'] else money(total * units / base['quantity'])
            amount = subtotal - allocated
            allocated = subtotal
        yield {**base, 'quantity': qty, 'line_amount': amount,
               'unit_price': amount / qty if amount is not None else None,
               'reason_codes': [*part['reason_codes'], *base['reason_codes']],
               'evidence': {**base['evidence'], **part['evidence']}}


def assemble(lines, finance_rows, estimate):
    """纯组装：按订单行/SKU匹配实际金额，部分发货仅补剩余数量，不复制ASIN收入。"""
    results = []; matched_qty = {}; fees = {}; financial_qty = {}; financial_sales = {}; unfinished = {}
    financial_free_replacements = {}
    price_gaps, confirmed = {}, {}
    packages = shipments(finance_rows)
    grouped, products = {}, {}
    for line in lines:
        grouped.setdefault((line['amazon_order_id'],line['seller_sku']),[]).append(line)
    for package in packages:
        for item in package['items']:
            products.setdefault((package['amazon_order_id'],item['sku']),[]).append(item)
    for frow in packages:
        for item in frow['items']:
            index = item['item_no']
            sku,qty,item_id = item['sku'],item['quantity'],item['order_item_id']
            if not sku or not qty:
                raise PriceUnavailable('financial_product_context_ambiguous')
            key = frow['amazon_order_id'],sku
            candidates = [r for r in grouped.get(key,[]) if
                          (not item['asin'] or item['asin'] == r['asin']) and (not item_id or item_id == r['order_item_id'])]
            equivalent = _identical_lines(candidates,products[key])
            if equivalent:
                candidates = sorted((r for r in candidates if r['id'] not in matched_qty),key=lambda r:r['id'])[:1]
            if len(candidates) != 1:
                raise PriceUnavailable('financial_order_line_ambiguous')
            line = candidates[0]; identity = line['id']
            matched_qty[identity] = matched_qty.get(identity, 0) + qty
            replacement = _free_fba_replacement(line)
            result = resolve(projected=item, quantity=qty, currency='USD', free_fba_replacement=replacement)
            if item.get('adjustment'):
                result['evidence']['adjustment'] = item['adjustment']
            if equivalent:
                result['evidence']['match_basis'] = 'equivalent_lines_by_quantity'
            if replacement and result['line_amount'] == 0:
                financial_free_replacements[sku] = financial_free_replacements.get(sku, 0) + qty
            if result['source'] == 'fba_replacement_financial':
                result['evidence']['financial_item_total'] = dict(currencyCode='USD',currencyAmount=item['item_amount'])
            result['evidence'].update(fba=item['fba'], commission=item['commission'], transaction_id=frow['transaction_id'], transaction_status=frow['transaction_status'], item_index=index)
            financial_qty[sku] = financial_qty.get(sku, 0) + qty
            if result['status'] == 'unavailable' or result['line_amount'] is None:
                result['reason_codes'].append('report_financial_price_fallback')
                price_gaps.setdefault(identity, []).append(result)
            else:
                results.append((line, result, line['order_item_id']))
                confirmed[identity] = confirmed.get(identity, Decimal(0)) + result['line_amount']
                financial_sales[sku] = financial_sales.get(sku, Decimal(0)) + result['line_amount']
            # 成本仍使用原有FBA/佣金解析，不引入新的费用算法。
            fba,commission = item['fba'],item['commission']
            entry = fees.setdefault(sku, {'fba':Decimal(0), 'commission':Decimal(0)})
            entry['fba'] += Decimal(str(fba)); entry['commission'] += Decimal(str(commission))

    for line in lines:
        qty = max(line['quantity_ordered'] or 0, line['quantity_shipped'] or 0)
        remaining = qty - matched_qty.get(line['id'], 0)
        if qty <= 0 or remaining < 0:
            raise PriceUnavailable('order_financial_quantity_mismatch')
        gaps = price_gaps.get(line['id'], [])
        if not remaining and not gaps:
            continue
        sku = line['seller_sku']
        parts = list(gaps)
        if remaining:
            parts.append(dict(quantity=remaining, reason_codes=[], evidence={}))
        needed = sum(p['quantity'] for p in parts)
        base = _remaining_price(line, qty, needed, confirmed.get(line['id'], Decimal(0)), bool(gaps), estimate)
        for result in _allocate_price(base, parts):
            results.append((line, result, line['order_item_id']))
            if result['evidence'].get('transaction_id'):
                # 该包裹已计实际费用，不能再次按报价估算费用。
                if result['line_amount'] is not None:
                    financial_sales[sku] = financial_sales.get(sku, Decimal(0)) + result['line_amount']
                continue
            entry = unfinished.setdefault(sku, {'qty':0, 'fee_estimate_qty':0, 'sales':Decimal(0)})
            entry['qty'] += remaining
            if not (_free_fba_replacement(line) and result['line_amount'] == 0):
                entry['fee_estimate_qty'] += remaining
            if result['line_amount'] is not None:
                entry['sales'] += result['line_amount']

    return {'results':results, 'financial_qty':financial_qty, 'financial_sales':financial_sales,
            'financial_free_replacements':financial_free_replacements,
            'fees':fees, 'unfinished':unfinished, 'order_count':len({r['amazon_order_id'] for r in lines})}


def _report_quote(line, qty, at, payload, snapshot=None, *, standard_only=False):
    """报表暂估均按下单时刻计算，降级时可只验证 Listing 报价。"""
    # 只隔离报价内容解析异常。数据库、订单归属和核算校验异常必须继续上抛。
    try:
        return _resolve_report_quote(line, qty, at, payload, snapshot, standard_only)
    except (KeyError, TypeError, AttributeError, InvalidOperation, OverflowError):
        return repo.missing(qty, 'USD', 'invalid_report_quote', snapshot)


def _resolve_report_quote(line, qty, at, payload, snapshot, standard_only):
    if standard_only:
        offer_fields = {'audience', 'currency', 'start_at', 'end_at', 'our_price'}
        payload = {'products': [
            {**product, 'offers': [{k: v for k, v in offer.items() if k in offer_fields}
                                  for offer in product['offers']]}
            for product in payload.get('products', [])
            if product.get('sku') == line['seller_sku'] and product.get('asin') == line['asin']
        ]}
    return resolve(payload=payload, sku=line['seller_sku'], asin=line['asin'], at=at,
                   quantity=qty, audience='B2B' if line['is_business_order'] else 'ALL',
                   snapshot_id=snapshot['id'] if snapshot else None,
                   retrospective=bool(snapshot and snapshot['captured_at'].replace(tzinfo=timezone.utc) > at))


def _matching_quotes(first, second):
    return (first['status'] == second['status'] == 'estimated'
            and first['line_amount'] == second['line_amount']
            and first['source'] == second['source']
            and {k: v for k, v in first['evidence'].items() if k != 'snapshot_id'}
            == {k: v for k, v in second['evidence'].items() if k != 'snapshot_id'})


def _catalog_quote(line, qty, at, payload, evidence):
    """先用有明确排期的 Listing 优惠价，无可用优惠价时再取基础售价。"""
    catalog = {'products': payload.get('products', [])}
    result = _report_quote(line, qty, at, catalog)
    if result['status'] == 'unavailable':
        result = _report_quote(line, qty, at, catalog, standard_only=True)
    if result['status'] == 'estimated':
        result['reason_codes'].append('report_catalog_estimate')
        result['evidence'].update(evidence)
    return result


def day_data(shop_id, day, *, connection=None):
    """冻结取价审计供报表复用。暂估资料缺失时生成已知金额小计。"""
    conn = connection or get_db_connection()
    try:
        with conn.cursor() as cur:
            account = repo.scope(cur, shop_id)
            if account[1] != 'ATVPDKIKX0DER':
                raise PriceUnavailable('report_currency_not_supported')
            start,stop = bounds(day)
            cur.execute('''SELECT o.order_status,oi.id,oi.amazon_order_id,oi.order_item_id,oi.seller_sku,oi.asin,
                oi.quantity_ordered,oi.quantity_shipped,oi.item_price_amount,oi.item_price_currency_code,
                oi.promotion_discount_amount,oi.promotion_discount_currency_code, o.purchase_date,o.is_business_order,
                o.is_replacement_order,o.replaced_order_id,o.fulfillment_channel,o.order_total_amount
                FROM amazon_orders o JOIN amazon_order_items oi ON o.shop_id=oi.shop_id AND o.amazon_order_id=oi.amazon_order_id
                WHERE o.shop_id=%s AND o.purchase_date>=%s AND o.purchase_date<%s AND o.marketplace_id=%s AND oi.marketplace_id=%s
                AND o.order_status NOT IN ('Canceled','PendingAvailability')''', (shop_id, start, stop, account[1], account[1]))
            lines = list(cur.fetchall())
            cur.execute('''SELECT COUNT(*) AS expected FROM amazon_orders WHERE shop_id=%s AND purchase_date>=%s AND purchase_date<%s
                AND marketplace_id=%s AND order_status NOT IN ('Canceled','PendingAvailability')''', (shop_id, start, stop,account[1]))
            if cur.fetchone()['expected'] != len({r['amazon_order_id'] for r in lines}):
                raise PriceUnavailable('order_items_incomplete_or_scope_mismatch')
            account_finance = active_account(cur,shop_id)
            if not supported(account_finance) or (account_finance.market,account_finance.credential,account_finance.region)!=account[1:]:
                raise PriceUnavailable('financial_scope_mismatch')
            orders = {}
            for line in lines:
                orders.setdefault(line['amazon_order_id'],set()).add(line['seller_sku'])
            refund_sources = []
            finance,refunds = by_orders(cur,account_finance,orders,refund_sources)
            snapshots = {}
            listing_offers = {}
            first_ready = None
            first_ready_loaded = False

            def estimate(line, qty):
                nonlocal first_ready, first_ready_loaded
                at = line['purchase_date'].replace(tzinfo=repo.BUSINESS_ZONE).astimezone(timezone.utc)
                if at not in snapshots:
                    snapshots[at] = repo.snapshot(cur, account, at)
                row, error = snapshots[at]
                result = None
                if error == 'price_snapshot_unavailable':
                    if not first_ready_loaded:
                        first_ready = repo.first_ready_snapshot(cur, account)
                        first_ready_loaded = True
                    if first_ready:
                        row, error = first_ready, first_ready.get('payload_error')
                if not error:
                    result = _report_quote(line, qty, at, row['payload'], row)
                    result['evidence']['captured_at'] = row['captured_at']
                    if row['captured_at'].replace(tzinfo=timezone.utc) > at:
                        result['reason_codes'].append('later_snapshot_estimate')
                    if result['status'] == 'estimated':
                        return result

                # 失败记录保留在审计中，完整历史报价仍可用作暂估。
                available = row
                failure = repo.missing(qty, 'USD', error, row) if error else result
                if error == 'price_sync_failed':
                    available = repo.snapshot_record(cur, account, at, ready_only=True)
                    if available:
                        repo.load_payload(available)
                        after = repo.next_ready_snapshot(cur, account, at) if repo.snapshot_is_fresh(available, at) else None
                        if after:
                            before_quote = _report_quote(line, qty, at, available['payload'], available)
                            after_quote = _report_quote(line, qty, at, after['payload'], after)
                            if _matching_quotes(before_quote, after_quote):
                                before_quote['reason_codes'].append('report_sync_gap_estimate')
                                before_quote['evidence'].update(
                                    captured_at=available['captured_at'], verified_snapshot_id=after['id'],
                                    verified_captured_at=after['captured_at'], failed_snapshot_id=row['id'],
                                    sync_error_code=row['error_code'])
                                return before_quote

                fallback_evidence = {'quote_gap_reasons': failure['reason_codes'].copy(),
                                     'failed_snapshot_id': row['id'] if error == 'price_sync_failed' else None,
                                     'sync_error_code': row.get('error_code') if row else None}
                if failure['evidence'].get('promotion_issue'):
                    fallback_evidence['promotion_issue'] = failure['evidence']['promotion_issue']
                if available:
                    repo.load_payload(available)
                    quoted = _catalog_quote(line, qty, at, available['payload'],
                                            {**fallback_evidence, 'snapshot_id': available['id'],
                                             'captured_at': available['captured_at']})
                    if quoted['status'] == 'estimated':
                        return quoted

                key = (line['seller_sku'], line['asin'])
                if key not in listing_offers:
                    listing_offers[key] = repo.listing_offer(cur, account, *key)
                listing = listing_offers[key]
                if listing:
                    offers, synced_at = listing
                    quoted = _catalog_quote(line, qty, at, offers,
                                            {**fallback_evidence, 'listing_synced_at': synced_at})
                    if quoted['status'] == 'estimated':
                        return quoted
                failure['reason_codes'].append('report_price_unavailable')
                return failure

            data = assemble(lines, finance, estimate)
            data.update(refunds=refunds, refund_sources=refund_sources, account=account_finance)
            warnings = {'catalog_estimates': 0, 'sync_gap_estimates': 0, 'missing_prices': {},
                        'price_fallbacks': {}}
            for line, result, identifier in data['results']:
                result['evidence'].update(ordered_at=line['purchase_date'].replace(tzinfo=repo.BUSINESS_ZONE).isoformat(),
                    asin=line['asin'], audience='B2B' if line['is_business_order'] else 'ALL')
                if result['source'] in ('fba_replacement_financial', 'fba_replacement_order'):
                    result['evidence'].update(is_replacement_order=line['is_replacement_order'],
                        has_distinct_original_order=True, fulfillment_channel=line['fulfillment_channel'],
                        order_total_amount=line['order_total_amount'])
                repo.audit(cur, account, line['amazon_order_id'], identifier, line['seller_sku'], day, result)
                reasons = result['reason_codes']
                sku = line['seller_sku']
                if 'report_financial_price_fallback' in reasons or 'report_order_price_fallback' in reasons:
                    fallback = warnings['price_fallbacks'].setdefault(sku, {'qty': 0, 'reasons': []})
                    fallback['qty'] += result['quantity']
                    fallback['reasons'] = list(dict.fromkeys([*fallback['reasons'], *reasons]))
                if result['line_amount'] is None:
                    missing = warnings['missing_prices']
                    missing[sku] = missing.get(sku, 0) + result['quantity']
                if 'report_sync_gap_estimate' in reasons:
                    warnings['sync_gap_estimates'] += 1
                elif 'report_catalog_estimate' in reasons:
                    warnings['catalog_estimates'] += 1
            warnings['unassigned_refund'] = str(refunds.get(None,0))
            data['pricing_warnings'] = warnings
        if connection is None:
            conn.commit()
        return data
    except Exception:
        if connection is None:
            conn.rollback()
        raise
    finally:
        if connection is None:
            conn.close()


def sync(shop_id):
    """无平台写入。账户锁防重，网络采集期间不持有业务写事务。"""
    from services.shops.clients import get_sp_api_client
    from services.shops.repository import get_shop_by_id
    from .promotions import collect, collect_products
    conn = get_db_connection(); locked = False; account = None
    lock = 'selling_price_sync:' + str(shop_id)
    stage = 'account'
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
        stage = 'promotions'
        promotions = collect(client, account[1])
        stage = 'listings'
        products = collect_products(client, account[1])
        stage = 'publish'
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
                repo.save_snapshot(cur, account, {'stage': stage}, 'failed', code)
            conn.commit()
        # 只披露阶段与原因码，避免输出原始平台回包。
        raise PriceUnavailable(f'selling_price_sync_failed:{code}:stage={stage}') from None
    finally:
        if locked:
            with conn.cursor() as cur:
                cur.execute('SELECT RELEASE_LOCK(%s)', (lock,))
        conn.close()
