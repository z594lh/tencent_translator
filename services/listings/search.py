"""按店铺当前站点筛选刊登，先确定分页身份，再装载当前页详情。"""
from services.permissions.shop_scope import current as shop_scope
import json
import re
from datetime import datetime, timezone

from core.database import get_db_connection
from core.money import money, number
from services.listing_performance import ownership_repository
from services.listings import competitors
from services.listings.bsr import attach_bsr_info, MARKETPLACE_DOMAINS
from services.selling_prices import promotion_view
from services.selling_prices.resolver import active, discounted_amount, instant, matches_product, quote
from services.costing.listing_prices import attach_cost_prices


def _conditions(shop, args):
    where, params = ['l.is_deleted=0', 's.status=1', shop_scope().condition('l.shop_id')], []
    if shop is not None:
        where.append('l.shop_id=%s')
        params.append(shop)
    if args.get('listing_id'):
        where.append('l.id=%s')
        params.append(int(args['listing_id']))
    for key in ('sku', 'asin', 'product_type', 'parent_sku'):
        if args.get(key):
            where.append(f'l.{key}=%s')
            params.append(args[key])
    if args.get('status'):
        where.append('FIND_IN_SET(%s,l.status)>0')
        params.append(args['status'])
    issue = """SELECT 1 FROM amazon_listing_issues i WHERE i.shop_id=l.shop_id AND i.sku=l.sku
               AND i.marketplace_id=l.marketplace_id AND BINARY i.sku=BINARY l.sku"""
    if args.get('severity'):
        where.append('EXISTS (' + issue + ' AND i.severity=%s)')
        params.append(args['severity'])
    if args.get('has_issues', '').lower() in ('1', 'yes', 'on', 'true'):
        where.append('EXISTS (' + issue + ')')
    for key, op in [('sync_from', '>='), ('sync_to', '<')]:
        if args.get(key):
            end = ' + INTERVAL 1 DAY' if key == 'sync_to' else ''
            where.append(f'l.sync_time {op} %s' + end)
            params.append(datetime.strptime(args[key], '%Y-%m-%d'))
    term = args.get('keyword', '')
    order, priority = '', []
    if term:
        # 搜索字段仅映射到此处列白名单，不拼接请求中的 SQL 标识符。
        columns = {'sku': 'l.sku', 'asin': 'l.asin', 'fn_sku': 'l.fn_sku', 'brand': 'l.brand',
                   'name': 'p.product_name', 'title': 'l.item_name'}
        field = args.get('search_field') or 'all'
        if field == 'exact_sku':
            where.append('l.sku=%s AND BINARY l.sku=BINARY %s')
            params.extend([term, term])
            return ' AND '.join(where), params, order, priority, issue
        if field != 'all' and field not in columns:
            raise ValueError('不支持的搜索范围')
        codes = ('sku', 'asin', 'fn_sku')
        words = list(dict.fromkeys(w.strip() for w in re.split(r'[\n\r,，;；\t]+', term) if w.strip()))
        if field in (*codes, 'all') and len(words) > 1:
            if len(words) > 100:
                raise ValueError('一次最多查询 100 个商品编码')
            marks = ','.join(['%s'] * len(words))
            keys = codes if field == 'all' else (field,)
            where.append('(' + ' OR '.join(f'{columns[k]} IN ({marks})' for k in keys) + ')')
            params.extend(words * len(keys))
        else:
            keys = tuple(columns) if field == 'all' else (field,)
            where.append('(' + ' OR '.join(f"{columns[k]} LIKE %s ESCAPE '!'" for k in keys) + ')')
            literal = term.replace('!', '!!').replace('%', '!%').replace('_', '!_')
            params.extend(['%' + literal + '%'] * len(keys))
            exact = codes if field == 'all' else keys
            order = 'IF(' + ' OR '.join(f'{columns[k]}=%s' for k in exact) + ',0,1),'
            priority = [term] * len(exact)
    return ' AND '.join(where), params, order, priority, issue


def _coupon_preview(row, coupon, price):
    """美国站单张普通券按折后价试算。仅用于 Listing 展示，不作为订单成交价。"""
    if (row['marketplace_id'] != 'ATVPDKIKX0DER' or row['currency'] != 'USD'
            or coupon.get('couponType') != 'STANDARD' or coupon.get('customerSegments')
            or coupon.get('customerSegment') or coupon.get('purchaseRequirements')):
        return None
    selection = coupon.get('selection') or {}
    details = selection.get('selectionDetails') or {}
    if selection.get('type') != 'ITEMS' or coupon.get('issues') or details.get('issues'):
        return None
    items = [i for i in details.get('items') or [] if matches_product(i, row['sku'], row['asin'])]
    if len(items) != 1 or items[0].get('benefit'):
        return None
    benefit = coupon.get('benefit') or {}
    value, error = discounted_amount(price, benefit.get('discount') or {}, row['currency'])
    if error or not 0 <= value < price:
        return None
    return money(value, row['currency'])


def _activity_price(row, offers, at, context, *, previous_offers=None):
    """活动排期始终按现在核对，历史参考价只使用上次成功采集时的报价。"""
    state, matches = context or ('not_synced', [])
    row.pop('before_coupon', None)
    row['activity_price'] = None
    row['activity_state'] = 'none'
    historical = state in ('stale', 'failed')
    if historical:
        if state == 'failed':
            row['activity_state'] = 'failed'
        if not matches:
            return
    elif state != 'ready':
        row['activity_state'] = state
        return
    quoted_at = instant(row.get('activity_snapshot_at')) if historical else at
    applicable, coupons = [], []
    for item in matches:
        schedule = item.get('schedule') or {}
        running = active(schedule, at)
        if running is False:
            continue
        if historical and (not quoted_at or not instant(schedule.get('startDate'))
                           or not instant(schedule.get('endDate')) or not active(schedule, quoted_at)):
            row['activity_state'] = 'conditional'
            return
        if not running or item.get('status') != 'RUNNING' or not item.get('promotionId'):
            row['activity_state'] = 'conditional'
            return
        if item.get('promotionType') == 'COUPON':
            coupons.append(item)
        else:
            applicable.append(item)
    if not coupons and not applicable and (historical or row.get('discounted_price') is None):
        return
    if historical:
        offers = previous_offers
    if not row.get('currency') or not isinstance(offers, list) or not offers or (
            not historical and row.get('our_price') is None):
        row['activity_state'] = 'missing'
        return
    scoped = [o for o in offers if isinstance(o, dict)
              and o.get('marketplace_id', row['marketplace_id']) == row['marketplace_id']]
    item = dict(sku=row['sku'], asin=row['asin'], offers=scoped)
    try:
        result = quote({'products': [item], 'promotions': applicable}, sku=row['sku'], asin=row['asin'],
                       currency=row['currency'], at=quoted_at)
        if coupons:
            row['activity_state'] = 'conditional'
            price = result['unit_price']
            if (price is not None and len(coupons) == 1 and result['source'] != 'listing_discount'
                    and (historical or row.get('discounted_price') is None)
                    and all(p.get('promotionType') in ('PRICE_DISCOUNT', 'DEAL') for p in applicable)):
                after = _coupon_preview(row, coupons[0], price)
                if after is not None:
                    row.update(activity_state='coupon', activity_price=after, before_coupon=price)
            return
    except (ValueError, KeyError, TypeError, AttributeError, ArithmeticError):
        row['activity_state'] = 'missing'
        return
    if result['unit_price'] is None or result['source'] == 'listing':
        row['activity_state'] = 'conditional'
    else:
        row['activity_state'] = 'estimated'
        row['activity_price'] = result['unit_price']


def _current_price(row, at):
    """仅展示公开报价，条件优惠走活动摘要。排期无法确认时不推算成交价。"""
    raw = row.pop('offer_json')
    row['business_price'] = None
    row['business_currency'] = None
    if not raw:
        # 没有可确认的排期，不把缓存折扣当成当前价格。
        row['discounted_price'] = None
        return
    offers = json.loads(raw) or []
    if not isinstance(offers, list):
        row['discounted_price'] = None
        return
    prices = {'our_price': set(), 'discounted_price': set()}
    business = set()
    for offer in offers:
        if not isinstance(offer, dict) or offer.get('audience', 'ALL') not in ('ALL', 'B2B'):
            continue
        if offer.get('marketplace_id', row['marketplace_id']) != row['marketplace_id']:
            continue
        bounds = {k: v.get('value') if isinstance(v, dict) else v for k, v in offer.items()
                  if k in ('start_at', 'end_at')}
        enterprise = offer.get('audience') == 'B2B'
        if not active(bounds, at) or not offer.get('currency') or (not enterprise and offer['currency'] != row['currency']):
            continue
        for field, values in prices.items():
            if enterprise and field != 'our_price':
                continue
            for entry in offer.get(field) or []:
                if not isinstance(entry, dict):
                    continue
                for span in entry.get('schedule') or []:
                    if not isinstance(span, dict) or not active(span, at):
                        continue
                    if field == 'discounted_price' and not (span.get('start_at') and span.get('end_at')):
                        continue
                    price = number(span.get('value_with_tax'))
                    if price is not None and price >= 0:
                        if enterprise:
                            business.add((price, offer['currency']))
                        else:
                            values.add(price)
    if len(business) == 1:
        row['business_price'], row['business_currency'] = next(iter(business))
    for field, values in prices.items():
        row[field] = next(iter(values)) if len(values) == 1 else None
    if row['our_price'] is None or row['discounted_price'] == row['our_price']:
        row['discounted_price'] = None
    return offers


def _select(rows, args, actor):
    tab = args.get('tab') or 'all'
    counts = dict.fromkeys(('all', 'mine', 'buyable', 'offline', 'issues', 'promo'), 0)
    if tab not in counts:
        raise ValueError('未知的 Listing 筛选')
    bounds = [number(args.get(k)) for k in ('min_price', 'max_price')]
    selected, owners = [], {}
    for row in rows:
        owner = row.pop('ownership')['current'] or {}
        row['owner_id'], row['owner_name'] = owner.get('owner_user_id'), owner.get('owner_name')
        if row['owner_id']:
            owners[row['owner_id']] = row['owner_name']
        if args.get('owner') and args['owner'] != str(row['owner_id'] or 0):
            continue
        kind = 'parent' if (row['parentage_level'] or '').lower() in ('parent', 'variation_parent') else (
            'child' if row['parent_sku'] else 'single')
        row['kind'] = kind
        if args.get('kind') and kind != args['kind']:
            continue
        price = row['discounted_price'] if row.get('discounted_price') is not None else row.get('our_price')
        if any(v is not None for v in bounds) and (price is None or
                (bounds[0] is not None and price < bounds[0]) or (bounds[1] is not None and price > bounds[1])):
            continue
        summary = row.get('promotion_summary') or {}
        promo = bool(summary and not summary['upcoming_only'] and not summary['previous_snapshot'])
        promotion_state = ('unknown' if summary.get('previous_snapshot') else 'active' if promo else
                           'upcoming' if summary.get('upcoming_only') else 'none')
        if args.get('promo') and args['promo'] != promotion_state:
            continue
        buyable = 'BUYABLE' in (row['status'] or '').split(',')
        flags = dict(all=True, mine=bool(actor and actor == row['owner_id']),
                     buyable=kind != 'parent' and buyable, offline=kind != 'parent' and not buyable,
                     issues=bool(row.pop('issue_flag')), promo=promo)
        for key in counts:
            counts[key] += int(flags[key])
        if flags[tab]:
            selected.append(row)
    return selected, counts, owners


_OFFER = """CASE WHEN JSON_VALID(l.attributes_json)
            THEN JSON_EXTRACT(l.attributes_json,'$.purchasable_offer') END AS offer_json"""
_BASE = """ FROM amazon_listings l JOIN amazon_shops s ON s.id=l.shop_id
            AND BINARY s.marketplace_id=BINARY l.marketplace_id AND BINARY s.seller_id=BINARY l.seller_id """
_PRODUCT_JOIN = """ LEFT JOIN product_sales p ON p.shop_id=l.shop_id AND p.listing_id=l.id AND p.seller_sku=l.sku COLLATE utf8mb4_bin
                         AND p.status=1 AND (NULLIF(p.asin,'') IS NULL OR BINARY p.asin=BINARY l.asin) """
_JOIN = _BASE + """ LEFT JOIN amazon_listing_offers o ON o.shop_id=l.shop_id AND o.sku=l.sku
            AND o.marketplace_id=l.marketplace_id AND o.audience='ALL' AND BINARY o.sku=BINARY l.sku """


def search_listings(shop_id, query, actor_id=None, *, can_price=False):
    args = {k: str(v).strip() for k, v in query.items() if v is not None}
    page = max(1, int(args.get('page', 1)))
    size = int(args.get('page_size', 20))
    if not 1 <= size <= 500:
        size = 20
    for key in ('min_price', 'max_price'):
        if args.get(key) and (number(args[key]) is None or number(args[key]) < 0):
            raise ValueError('售价筛选需填写非负金额')
    if args.get('min_price') and args.get('max_price') and number(args['min_price']) > number(args['max_price']):
        raise ValueError('最低售价不能高于最高售价')
    at = datetime.now(timezone.utc)
    where, params, order, priority, issue = _conditions(shop_id, args)
    price_filter = bool(args.get('min_price') or args.get('max_price'))
    grouped = args.get('group') == 'family'
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            if args.get('suggest') == '1':
                # 按唯一主键续页，避免大偏移量。首屏不加载商品明细或快照。
                if args.get('before_id'):
                    where += ' AND l.id < %s'
                    params.append(int(args['before_id']))
                # 先按刊登主键倒序取数，避免多店列表先按店铺连接再对全部候选排序。
                cur.execute(f"""SELECT STRAIGHT_JOIN l.id,l.shop_id,s.shop_name,l.marketplace_id,l.sku,l.asin,
                                    COALESCE(NULLIF(p.product_name,''),l.item_name) AS product_name
                               {_BASE} {_PRODUCT_JOIN} WHERE {where}
                               ORDER BY l.id DESC LIMIT 21""", params)
                candidates = list(cur.fetchall())
                return {'list': candidates[:20], 'has_more': len(candidates) > 20}
            # 排期属性只为价格筛选或可见行解析，避免传输全量文案与历史记录。
            extra = ',o.our_price,o.currency,o.discounted_price,' + _OFFER if price_filter else ''
            cur.execute(f"""SELECT l.id,l.shop_id,l.sku,l.marketplace_id,l.asin,l.parent_sku,l.parentage_level,
                         l.status,p.product_name,EXISTS ({issue}) AS issue_flag {extra}
                         {_JOIN if price_filter else _BASE}
                         {_PRODUCT_JOIN}
                         WHERE {where} ORDER BY {order}l.created_date DESC,l.last_updated_date DESC,l.id DESC""",
                        params + priority)
            rows = list(cur.fetchall())
            for offset in range(0, len(rows), 500):
                ownership_repository.attach(cur, rows[offset:offset+500], at.replace(tzinfo=None))
            by_shop = {}
            for row in rows:
                by_shop.setdefault(row['shop_id'], []).append(row)
            pricing = {} if args.get('workspace') == '1' else None
            for sid, scoped in by_shop.items():
                promotion_view.attach_summaries(cur, sid, scoped, at=at, pricing=pricing)
            if price_filter:
                for row in rows:
                    _current_price(row, at)
            rows, counts, owners = _select(rows, args, actor_id)
            groups = {}
            for row in rows:
                key = (row['shop_id'], row['marketplace_id'], row['parent_sku'] or row['sku']) if grouped else row['id']
                groups.setdefault(key, []).append(row)
            start = (page - 1) * size
            selected = list(groups.values())[start:start + size]
            visible = [r for group in selected for r in sorted(group, key=lambda r: r['kind'] != 'parent')]
            for pos in range(0, len(visible), 200):
                _hydrate(cur, visible[pos:pos + 200], at, pricing)
            result = dict(list=visible, total=len(groups), page=page, page_size=size)
            if args.get('workspace') == '1':
                if can_price:
                    attach_cost_prices(cur, visible)
                result.update(viewer_id=actor_id, counts=counts, owners=owners, matched=len(rows))
            else:
                for row in visible:
                    for field in ('owner_id','owner_name','product_name','kind','amazon_url','shop_name','business_price','business_currency'):
                        row.pop(field, None)
            return result
    finally:
        conn.close()


def _hydrate(cur, rows, at, pricing):
    marks = ','.join(['%s'] * len(rows))
    ids = [r['id'] for r in rows]
    cur.execute(f"""SELECT l.id,l.seller_id,l.product_type,l.condition_type,l.fn_sku,l.item_name,
                l.title_differentiation,l.brand,s.shop_name,l.created_date,l.last_updated_date,l.main_image_url,
                l.main_image_height,l.main_image_width,l.number_of_items,l.child_relationship_type,
                l.variation_theme,l.country_of_origin,l.manufacturer,l.sync_time,l.created_at,l.updated_at
                ,o.our_price,o.discounted_price,o.currency,{_OFFER}
                {_JOIN} WHERE l.id IN ({marks})""", ids)
    by_id = {r['id']: r for r in cur.fetchall()}
    for row in rows:
        row.update(by_id[row['id']])
        offers = _current_price(row, at)
        if pricing is not None:
            matches, previous = pricing.get(row['id'], ([], None))
            _activity_price(row, offers or [], at, (row.get('activity_sync_state', 'not_synced'), matches),
                            previous_offers=previous)
        domain = MARKETPLACE_DOMAINS.get(row['marketplace_id'])
        row['amazon_url'] = f"https://{domain}/dp/{row['asin']}" if domain and row['asin'] else None
        row['issues'] = []
    cur.execute(f"""SELECT l.id,i.issue_code,i.message,i.severity FROM amazon_listings l
                JOIN amazon_listing_issues i ON i.shop_id=l.shop_id AND i.marketplace_id=l.marketplace_id
                AND i.sku=l.sku AND BINARY i.sku=BINARY l.sku WHERE l.id IN ({marks}) ORDER BY i.id""", ids)
    indexed = {r['id']: r for r in rows}
    for issue in cur.fetchall():
        indexed[issue.pop('id')]['issues'].append(issue)
    competitors.attach(cur, rows)
    attach_bsr_info(rows, cur)
