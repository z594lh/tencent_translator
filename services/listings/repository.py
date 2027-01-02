"""商品刊登解析、同店写入与读取。"""
import json
from datetime import datetime, timezone
from core.database import get_db_connection
from services.incident_center import check
from services.shops.markets import sales_url
from services.products.suggestions import MISSING_SQL
from services.listings.bsr import attach_bsr_info
from services.listings.attributes import _extract_first_lang_value, _extract_first_plain_value, _extract_first_media_location


def _parse_listing_item(item, shop_id, marketplace_id, seller_id):
    """解析单个 Listing item，返回主表数据和子表数据"""
    sku = item.get('sku', '')
    summaries = item.get('summaries', [])
    attributes = item.get('attributes', {})
    issues = item.get('issues', [])

    matches = [entry for entry in summaries if entry.get('marketplaceId', marketplace_id) == marketplace_id]
    if len(matches) != 1 or not sku.strip() or not isinstance(attributes, dict) or not isinstance(issues, list):
        raise ValueError('Listing 身份或详情不完整')
    summary = matches[0]
    attributes = {
        key: [entry for entry in values if not isinstance(entry, dict)
              or entry.get('marketplace_id', marketplace_id) == marketplace_id]
        if isinstance(values, list) else values for key, values in attributes.items()
    }

    status_list = summary.get('status', []) or []
    status_str = ','.join(status_list) if isinstance(status_list, list) else str(status_list)

    main_image = summary.get('mainImage', {}) or {}

    brand = _extract_first_lang_value(attributes.get('brand'))
    item_name = _extract_first_lang_value(attributes.get('item_name'))
    title_differentiation = _extract_first_lang_value(attributes.get('title_differentiation'))
    product_description = _extract_first_lang_value(attributes.get('product_description'))
    manufacturer = _extract_first_lang_value(attributes.get('manufacturer'))
    country_of_origin = _extract_first_plain_value(attributes.get('country_of_origin'))
    number_of_items = _extract_first_plain_value(attributes.get('number_of_items'))
    variation_theme = None
    if attributes.get('variation_theme') and isinstance(attributes['variation_theme'], list):
        variation_theme = attributes['variation_theme'][0].get('name')

    parent_sku = None
    parentage_level = _extract_first_plain_value(attributes.get('parentage_level'))
    child_relationship_type = None
    rel_list = attributes.get('child_parent_sku_relationship', [])
    if rel_list and isinstance(rel_list, list):
        rel = rel_list[0]
        parent_sku = rel.get('parent_sku')
        child_relationship_type = rel.get('child_relationship_type')

    list_price = None
    list_price_currency = None
    lp_list = attributes.get('list_price', [])
    if lp_list and isinstance(lp_list, list):
        list_price = lp_list[0].get('value')
        list_price_currency = lp_list[0].get('currency')

    main_row = {
        'shop_id': shop_id,
        'marketplace_id': marketplace_id,
        'seller_id': seller_id,
        'sku': sku,
        'asin': summary.get('asin'),
        'product_type': summary.get('productType'),
        'condition_type': summary.get('conditionType'),
        'status': status_str,
        'fn_sku': summary.get('fnSku'),
        'item_name': item_name or summary.get('itemName'),
        'title_differentiation': title_differentiation,
        'brand': brand,
        'created_date': _iso_to_datetime(summary.get('createdDate')),
        'last_updated_date': _iso_to_datetime(summary.get('lastUpdatedDate')),
        'main_image_url': main_image.get('link'),
        'main_image_height': main_image.get('height'),
        'main_image_width': main_image.get('width'),
        'list_price': list_price,
        'list_price_currency': list_price_currency,
        'number_of_items': number_of_items,
        'parent_sku': parent_sku,
        'parentage_level': parentage_level,
        'child_relationship_type': child_relationship_type,
        'variation_theme': variation_theme,
        'country_of_origin': country_of_origin,
        'manufacturer': manufacturer,
        'product_description': product_description,
        'attributes_json': json.dumps(attributes, ensure_ascii=False) if attributes else '{}',
        'issues_json': json.dumps(issues, ensure_ascii=False) if issues else '[]',
    }

    bullets = []
    bp_list = attributes.get('bullet_point', [])
    if bp_list and isinstance(bp_list, list):
        for idx, bp in enumerate(bp_list):
            if isinstance(bp, dict) and bp.get('value'):
                bullets.append({
                    'shop_id': shop_id,
                    'sku': sku,
                    'marketplace_id': marketplace_id,
                    'sort_order': idx,
                    'content': bp['value'],
                    'language_tag': bp.get('language_tag', 'en_US')
                })

    images = []
    img_keys = ['main_product_image_locator'] + [f'other_product_image_locator_{index}' for index in range(1, 9)]
    for sort_idx, key in enumerate(img_keys):
        if key in attributes:
            loc = _extract_first_media_location(attributes[key])
            if loc:
                img_type = 'main' if key == 'main_product_image_locator' else key.replace('other_product_image_locator_', 'other_')
                images.append({
                    'shop_id': shop_id,
                    'sku': sku,
                    'marketplace_id': marketplace_id,
                    'image_type': img_type,
                    'media_location': loc,
                    'sort_order': sort_idx
                })

    issue_rows = []
    if issues and isinstance(issues, list):
        for iss in issues:
            if isinstance(iss, dict):
                issue_rows.append({
                    'shop_id': shop_id,
                    'sku': sku,
                    'marketplace_id': marketplace_id,
                    'issue_code': iss.get('code'),
                    'message': iss.get('message'),
                    'severity': iss.get('severity')
                })

    offers = []
    offer_list = attributes.get('purchasable_offer', [])
    if offer_list and isinstance(offer_list, list):
        for off in offer_list:
            if isinstance(off, dict):
                our_price = None
                op = off.get('our_price', [])
                if op and isinstance(op, list) and op[0].get('schedule'):
                    sched = op[0]['schedule']
                    if sched and isinstance(sched, list):
                        our_price = sched[0].get('value_with_tax')

                discounted_price = None
                dp = off.get('discounted_price', [])
                if dp and isinstance(dp, list) and dp[0].get('schedule'):
                    sched = dp[0]['schedule']
                    if sched and isinstance(sched, list):
                        discounted_price = sched[0].get('value_with_tax')

                offers.append({
                    'shop_id': shop_id,
                    'sku': sku,
                    'marketplace_id': marketplace_id,
                    'currency': off.get('currency'),
                    'audience': off.get('audience', 'ALL'),
                    'our_price': our_price,
                    'discounted_price': discounted_price,
                    'start_at': _iso_to_datetime(off.get('start_at', {}).get('value')) if isinstance(off.get('start_at'), dict) else None,
                    'end_at': _iso_to_datetime(off.get('end_at', {}).get('value')) if isinstance(off.get('end_at'), dict) else None,
                })

    return main_row, bullets, images, issue_rows, offers


def sync_listings_to_db(shop_id, marketplace_id, seller_id, items, *, full=None, binding=None):
    """
    批量同步 Listing 数据到数据库（含子表）
    返回: (synced_count, error, new_skus)
    """
    if not items:
        return 0, None, []

    conn = get_db_connection()
    count = 0
    new_skus = []
    try:
        with conn.cursor() as cursor:
            cursor.execute("""SELECT seller_id,marketplace_id,credential_group_id,region FROM amazon_shops
                              WHERE id=%s AND status=1 LOCK IN SHARE MODE""", (shop_id,))
            shop = cursor.fetchone()
            if (not shop or shop['seller_id'] != seller_id or shop['marketplace_id'] != marketplace_id
                    or (binding and (shop['credential_group_id'], shop['region'].strip().lower()) != binding)):
                raise ValueError("店铺授权或站点已变化，请重新同步")
            all_skus = [item.get('sku', '') for item in items]
            if len({sku.casefold() for sku in all_skus}) != len(items):
                raise ValueError("分页中出现重复或大小写冲突的 SKU，未覆盖原数据")
            existing_rows = {}
            if all_skus:
                placeholders = ','.join(['%s'] * len(all_skus))
                cursor.execute(
                    f"SELECT sku, fn_sku, asin, LENGTH(attributes_json) AS attrs_size FROM amazon_listings WHERE shop_id = %s AND marketplace_id = %s AND sku IN ({placeholders}) FOR UPDATE",
                    [shop_id, marketplace_id] + all_skus
                )
                existing_rows = {row['sku']: row for row in cursor.fetchall()}
            existing_skus = set(existing_rows.keys())
            if existing_skus.difference(all_skus):
                raise ValueError("SKU 大小写或排序规则冲突，未覆盖原数据")

            synced_asins = {}
            candidates = set()
            for item in items:
                main_row, bullets, images, issues, offers = _parse_listing_item(
                    item, shop_id, marketplace_id, seller_id
                )

                sku = main_row['sku']

                synced_asins[sku] = main_row['asin']
                if full is not None and (main_row['parentage_level'] or '').strip().lower() not in ('parent','variation_parent'):
                    candidates.add(sku)
                prior = existing_rows.get(sku)
                if prior and ((prior['asin'] and not main_row['asin']) or
                              ((prior['attrs_size'] or 0) > 2 and main_row['attributes_json'] == '{}')):
                    raise ValueError(f'{sku} 缺少原有 ASIN 或属性，保留原数据')
                if sku not in existing_skus:
                    new_skus.append(sku)

                # 1. 写入/更新主表
                sql_main = """
                    INSERT INTO amazon_listings (
                        shop_id, marketplace_id, seller_id, sku, asin, product_type, condition_type,
                        status, fn_sku, item_name, title_differentiation, brand, created_date, last_updated_date,
                        main_image_url, main_image_height, main_image_width,
                        list_price, list_price_currency, number_of_items,
                        parent_sku, parentage_level, child_relationship_type, variation_theme,
                        country_of_origin, manufacturer, product_description,
                        attributes_json, issues_json, sync_time, is_deleted
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s,
                        %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, %s, %s,
                        %s, %s, NOW(), 0
                    )
                    ON DUPLICATE KEY UPDATE
                        asin = VALUES(asin),
                        product_type = VALUES(product_type),
                        condition_type = VALUES(condition_type),
                        status = VALUES(status),
                        fn_sku = VALUES(fn_sku),
                        item_name = VALUES(item_name),
                        title_differentiation = VALUES(title_differentiation),
                        brand = VALUES(brand),
                        created_date = VALUES(created_date),
                        last_updated_date = VALUES(last_updated_date),
                        main_image_url = VALUES(main_image_url),
                        main_image_height = VALUES(main_image_height),
                        main_image_width = VALUES(main_image_width),
                        list_price = VALUES(list_price),
                        list_price_currency = VALUES(list_price_currency),
                        number_of_items = VALUES(number_of_items),
                        parent_sku = VALUES(parent_sku),
                        parentage_level = VALUES(parentage_level),
                        child_relationship_type = VALUES(child_relationship_type),
                        variation_theme = VALUES(variation_theme),
                        country_of_origin = VALUES(country_of_origin),
                        manufacturer = VALUES(manufacturer),
                        product_description = VALUES(product_description),
                        attributes_json = VALUES(attributes_json),
                        issues_json = VALUES(issues_json),
                        is_deleted = 0,
                        sync_time = NOW()
                """
                cursor.execute(sql_main, (
                    main_row['shop_id'], main_row['marketplace_id'], main_row['seller_id'], main_row['sku'],
                    main_row['asin'], main_row['product_type'], main_row['condition_type'],
                    main_row['status'], main_row['fn_sku'], main_row['item_name'],
                    main_row['title_differentiation'],
                    main_row['brand'], main_row['created_date'], main_row['last_updated_date'],
                    main_row['main_image_url'], main_row['main_image_height'], main_row['main_image_width'],
                    main_row['list_price'], main_row['list_price_currency'], main_row['number_of_items'],
                    main_row['parent_sku'], main_row['parentage_level'], main_row['child_relationship_type'],
                    main_row['variation_theme'],
                    main_row['country_of_origin'], main_row['manufacturer'], main_row['product_description'],
                    main_row['attributes_json'], main_row['issues_json']
                ))

                # 2. 清空并重建子表数据（带 shop_id）
                cursor.execute(
                    "DELETE FROM amazon_listing_bullets WHERE shop_id = %s AND sku = %s AND marketplace_id = %s",
                    (shop_id, sku, marketplace_id)
                )
                for b in bullets:
                    cursor.execute(
                        """INSERT INTO amazon_listing_bullets
                           (shop_id, sku, marketplace_id, sort_order, content, language_tag)
                           VALUES (%s, %s, %s, %s, %s, %s)""",
                        (b['shop_id'], b['sku'], b['marketplace_id'], b['sort_order'], b['content'], b['language_tag'])
                    )

                cursor.execute(
                    "DELETE FROM amazon_listing_images WHERE shop_id = %s AND sku = %s AND marketplace_id = %s",
                    (shop_id, sku, marketplace_id)
                )
                for img in images:
                    cursor.execute(
                        """INSERT INTO amazon_listing_images
                           (shop_id, sku, marketplace_id, image_type, media_location, sort_order)
                           VALUES (%s, %s, %s, %s, %s, %s)""",
                        (img['shop_id'], img['sku'], img['marketplace_id'], img['image_type'], img['media_location'], img['sort_order'])
                    )

                cursor.execute(
                    "DELETE FROM amazon_listing_issues WHERE shop_id = %s AND sku = %s AND marketplace_id = %s",
                    (shop_id, sku, marketplace_id)
                )
                for iss in issues:
                    cursor.execute(
                        """INSERT INTO amazon_listing_issues
                           (shop_id, sku, marketplace_id, issue_code, message, severity)
                           VALUES (%s, %s, %s, %s, %s, %s)""",
                        (iss['shop_id'], iss['sku'], iss['marketplace_id'], iss['issue_code'], iss['message'], iss['severity'])
                    )

                cursor.execute(
                    "DELETE FROM amazon_listing_offers WHERE shop_id = %s AND sku = %s AND marketplace_id = %s",
                    (shop_id, sku, marketplace_id)
                )
                for off in offers:
                    cursor.execute(
                        """INSERT INTO amazon_listing_offers
                           (shop_id, sku, marketplace_id, currency, audience, our_price, discounted_price, start_at, end_at)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                        (off['shop_id'], off['sku'], off['marketplace_id'], off['currency'], off['audience'],
                         off['our_price'], off['discounted_price'], off['start_at'], off['end_at'])
                    )

                count += 1

            # 先建档、后刊登时只补首次 ASIN。改卖家、改站点或重用 SKU 不得自动继承旧成本。
            # 利用当前批的绑定查询筛除完整档案。缺项才在提交后重新核对权限和实际空值。
            missing = (f",EXISTS(SELECT 1 FROM products p WHERE p.id=b.product_id AND p.status=1 "
                       f"AND ({MISSING_SQL})) needs_fill" if full is not None else "")
            cursor.execute(f"""SELECT seller_sku, seller_id, marketplace_id, asin {missing}
                FROM product_listing_bindings b WHERE shop_id=%s AND seller_sku IN ({placeholders})
                FOR UPDATE""", [shop_id,*all_skus])
            conflicts = []
            for product in cursor.fetchall():
                key = product['seller_sku']
                asin = synced_asins.get(key)
                if not product.get('needs_fill'):
                    candidates.discard(key)
                if (product['seller_id']!=seller_id or product['marketplace_id']!=marketplace_id
                        or (product['asin'] and product['asin']!=asin)):
                    conflicts.append(dict(code='product_identity',title='产品销售身份冲突，请核对关联',ref=key,sku=key))
                elif not product['asin'] and asin:
                    url = sales_url(marketplace_id,asin)
                    cursor.execute("""UPDATE product_listing_bindings SET asin=%s,
                        sales_url=COALESCE(NULLIF(sales_url,''),%s)
                        WHERE shop_id=%s AND seller_sku=%s AND NULLIF(asin,'') IS NULL""",(asin,url,shop_id,key))
            if full is not None:
                # 分页校验通过后，写入与软删必须同时生效。
                cursor.execute(f"""UPDATE amazon_listings SET is_deleted=1
                    WHERE shop_id=%s AND marketplace_id=%s AND is_deleted=0
                    AND sku NOT IN ({placeholders})""", [shop_id, marketplace_id] + all_skus)
                full['deleted'] = cursor.rowcount
                full['product_candidates'] = [sku for sku in all_skus if sku in candidates]
            conn.commit()
    except Exception as e:
        conn.rollback()
        return 0, str(e), []
    finally:
        conn.close()


    if conflicts:
        check('listing',None,conflicts,shop_id=shop_id,market=marketplace_id,scope=seller_id)
    return count, None, new_skus


def pricing_input(shop_id, sku):
    """只读在用刊登的报价，不加载文案图片等大字段，也不创建平台客户端。"""
    with get_db_connection() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT l.shop_id,l.sku,l.marketplace_id,l.product_type,l.status,l.issues_json,
                   s.seller_id,s.credential_group_id,LOWER(s.region) region,
                   CASE WHEN JSON_VALID(l.attributes_json)
                     THEN JSON_EXTRACT(l.attributes_json,'$.purchasable_offer') END offers_json
            FROM amazon_listings l JOIN amazon_shops s ON s.id=l.shop_id AND s.status=1
              AND BINARY s.marketplace_id=BINARY l.marketplace_id AND BINARY s.seller_id=BINARY l.seller_id
            WHERE l.shop_id=%s AND l.sku=%s AND BINARY l.sku=BINARY %s AND l.is_deleted=0
        """, (shop_id, sku, sku))
        return cur.fetchone()


def get_variant_inputs(shop_id, skus):
    """预览和提交共用同一批刊登快照，避免逐个加载图片、排名及报价。"""
    if not skus:
        return {}
    marks = ','.join(['%s'] * len(skus))
    with get_db_connection() as conn, conn.cursor() as cur:
        cur.execute(f"""
            SELECT l.id,l.sku,l.parent_sku,l.marketplace_id,l.product_type,l.attributes_json,
                   s.seller_id,s.credential_group_id,s.region
            FROM amazon_listings l JOIN amazon_shops s ON s.id=l.shop_id AND s.status=1
             AND BINARY s.marketplace_id=BINARY l.marketplace_id AND BINARY s.seller_id=BINARY l.seller_id
            WHERE l.shop_id=%s AND l.is_deleted=0 AND l.sku IN ({marks})
        """, [shop_id, *skus])
        return {r['sku']: r for r in cur.fetchall()}


def _get_listing_detail_from_db(shop_id, sku, *, rank_only=False, product_only=False):
    """从数据库查询单个 Listing 详情（含子表）"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            fields = "l.asin,l.marketplace_id" if rank_only else "l.*"
            cursor.execute(f"""
                SELECT {fields} FROM amazon_listings l JOIN amazon_shops s
                ON s.id=l.shop_id AND BINARY s.marketplace_id=BINARY l.marketplace_id
                AND BINARY s.seller_id=BINARY l.seller_id
                WHERE l.shop_id=%s AND l.sku=%s AND BINARY l.sku=BINARY %s AND l.is_deleted=0
            """, (shop_id, sku, sku))
            row = cursor.fetchone()
            if row and rank_only:
                attach_bsr_info([row], cursor)
                return row
            if not row:
                return None

            cursor.execute("""
                SELECT sort_order, content, language_tag
                FROM amazon_listing_bullets
                WHERE shop_id = %s AND sku = %s AND marketplace_id = %s AND BINARY sku=BINARY %s
                ORDER BY sort_order ASC
            """, (shop_id, sku, row["marketplace_id"], sku))
            row['bullets'] = cursor.fetchall()

            cursor.execute("""
                SELECT image_type, media_location, sort_order
                FROM amazon_listing_images
                WHERE shop_id = %s AND sku = %s AND marketplace_id = %s AND BINARY sku=BINARY %s
                ORDER BY sort_order ASC
            """, (shop_id, sku, row["marketplace_id"], sku))
            row['images'] = cursor.fetchall()
            if product_only:
                return row

            cursor.execute("""
                SELECT issue_code, message, severity
                FROM amazon_listing_issues
                WHERE shop_id = %s AND sku = %s AND marketplace_id = %s AND BINARY sku=BINARY %s
                ORDER BY id ASC
            """, (shop_id, sku, row["marketplace_id"], sku))
            row['issues'] = cursor.fetchall()

            cursor.execute("""
                SELECT currency, audience, our_price, discounted_price, start_at, end_at
                FROM amazon_listing_offers
                WHERE shop_id = %s AND sku = %s AND marketplace_id = %s AND BINARY sku=BINARY %s
                ORDER BY id ASC
            """, (shop_id, sku, row["marketplace_id"], sku))
            row['offers'] = cursor.fetchall()

            # 附加 BSR 摘要
            attach_bsr_info([row], cursor)

            return row
    finally:
        conn.close()


def _iso_to_datetime(iso_str):
    """将 ISO 8601 时间字符串转为 MySQL DATETIME 格式"""
    if not iso_str:
        return None
    value = datetime.fromisoformat(str(iso_str).replace('Z', '+00:00'))
    return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
