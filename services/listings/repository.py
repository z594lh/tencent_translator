"""商品刊登解析、同店写入与读取。"""
import json
from core.database import get_db_connection
from services.listings import competitors as listing_competitors
from services.selling_prices import promotion_view
from services.listings.bsr import attach_bsr_info, get_bsr_trend
from services.listings.attributes import _extract_first_lang_value, _extract_first_plain_value, _extract_first_media_location


def _parse_listing_item(item, shop_id, marketplace_id, seller_id):
    """解析单个 Listing item，返回主表数据和子表数据"""
    sku = item.get('sku', '')
    summaries = item.get('summaries', [])
    attributes = item.get('attributes', {})
    issues = item.get('issues', [])

    summary = summaries[0] if summaries and isinstance(summaries, list) else {}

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
    parentage_level = None
    child_relationship_type = None
    rel_list = attributes.get('child_parent_sku_relationship', [])
    if rel_list and isinstance(rel_list, list):
        rel = rel_list[0]
        parent_sku = rel.get('parent_sku')
        parentage_level = _extract_first_plain_value(attributes.get('parentage_level'))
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


def _sync_fnsku_to_products(fnsku_changes):
    """将 amazon_listings 中发生变化的 fnsku 同步到 products 表"""
    if not fnsku_changes:
        return

    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            for sku, fn_sku in fnsku_changes.items():
                cursor.execute(
                    """
                    UPDATE products
                    SET fnsku = %s,
                        updated_at = NOW()
                    WHERE seller_sku = %s
                      AND (fnsku IS NULL OR fnsku = '' OR fnsku != %s)
                    """,
                    (fn_sku, sku, fn_sku)
                )
        conn.commit()
        print(f"[FNSKU Sync] 已更新 {len(fnsku_changes)} 条 products fnsku")
    except Exception as e:
        print(f"[FNSKU Sync] 更新 products fnsku 失败: {str(e)}")
        conn.rollback()
    finally:
        conn.close()


def sync_listings_to_db(shop_id, marketplace_id, seller_id, items):
    """
    批量同步 Listing 数据到数据库（含子表）
    返回: (synced_count, error, new_skus)
    """
    if not items:
        return 0, None, []

    conn = get_db_connection()
    count = 0
    new_skus = []
    fnsku_changes = {}
    try:
        with conn.cursor() as cursor:
            all_skus = [item.get('sku', '') for item in items]
            existing_rows = {}
            if all_skus:
                placeholders = ','.join(['%s'] * len(all_skus))
                cursor.execute(
                    f"SELECT sku, fn_sku FROM amazon_listings WHERE shop_id = %s AND sku IN ({placeholders})",
                    [shop_id] + all_skus
                )
                existing_rows = {row['sku']: row for row in cursor.fetchall()}
            existing_skus = set(existing_rows.keys())

            for item in items:
                main_row, bullets, images, issues, offers = _parse_listing_item(
                    item, shop_id, marketplace_id, seller_id
                )

                sku = main_row['sku']

                if sku not in existing_skus:
                    new_skus.append(sku)

                # 检测 fnsku 变化，后续同步到 products 表
                old_fn_sku = (existing_rows.get(sku, {}).get('fn_sku') or '').strip()
                new_fn_sku = (main_row['fn_sku'] or '').strip()
                if new_fn_sku and old_fn_sku != new_fn_sku:
                    fnsku_changes[sku] = new_fn_sku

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

            conn.commit()
    except Exception as e:
        conn.rollback()
        return 0, str(e), []
    finally:
        conn.close()

    # 同步 fnsku 变化到 products 表（与 listing 主事务隔离，失败不影响 listing 同步）
    _sync_fnsku_to_products(fnsku_changes)

    return count, None, new_skus


def _get_listings_from_db(shop_id, sku=None, asin=None, product_type=None, status=None,
                          parent_sku=None, keyword=None, has_issues=None, page=1, page_size=20):
    """从数据库分页查询 Listing 列表"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            conditions = ["l.shop_id = %s", "l.is_deleted = 0"]
            params = [shop_id]

            if sku:
                conditions.append("l.sku = %s")
                params.append(sku)
            if asin:
                conditions.append("l.asin = %s")
                params.append(asin)
            if product_type:
                conditions.append("l.product_type = %s")
                params.append(product_type)
            if status:
                conditions.append("l.status LIKE %s")
                params.append(f"%{status}%")
            if parent_sku:
                conditions.append("l.parent_sku = %s")
                params.append(parent_sku)
            if keyword:
                conditions.append("(l.item_name LIKE %s OR l.brand LIKE %s OR l.sku LIKE %s)")
                like = f"%{keyword}%"
                params.extend([like, like, like])
            if has_issues and has_issues.lower() in ('1', 'true', 'yes', 'on'):
                conditions.append(
                    "EXISTS (SELECT 1 FROM amazon_listing_issues WHERE shop_id = l.shop_id AND sku = l.sku)"
                )
            where_clause = " AND ".join(conditions)

            cursor.execute(f"SELECT COUNT(*) as total FROM amazon_listings l WHERE {where_clause}", tuple(params))
            total = cursor.fetchone()['total']

            offset = (page - 1) * page_size
            sql = f"""
                SELECT
                    l.id, l.shop_id, l.marketplace_id, l.seller_id, l.sku, l.asin, l.product_type,
                    l.condition_type, l.status, l.fn_sku, l.item_name, l.title_differentiation, l.brand,
                    l.created_date, l.last_updated_date,
                    l.main_image_url, l.main_image_height, l.main_image_width,
                    o.our_price,
                    o.discounted_price,
                    o.currency,
                    l.number_of_items,
                    l.parent_sku, l.parentage_level, l.child_relationship_type, l.variation_theme,
                    l.country_of_origin, l.manufacturer,
                    l.sync_time, l.created_at, l.updated_at
                FROM amazon_listings l
                LEFT JOIN amazon_listing_offers o
                    ON o.shop_id = l.shop_id AND o.sku = l.sku AND o.audience = 'ALL'
                    AND o.id = (
                        SELECT MIN(o2.id) FROM amazon_listing_offers o2
                        WHERE o2.shop_id = l.shop_id AND o2.sku = l.sku AND o2.audience = 'ALL'
                    )
                WHERE {where_clause}
                ORDER BY l.created_date DESC, l.last_updated_date DESC
                LIMIT %s OFFSET %s
            """
            cursor.execute(sql, tuple(params + [page_size, offset]))
            rows = cursor.fetchall()

            # 当前页批量补充商品摘要，详情按需查询。
            listing_competitors.attach(cursor, rows)
            promotion_view.attach_summaries(cursor, shop_id, rows)
            if rows:
                skus = [r['sku'] for r in rows]
                placeholders = ','.join(['%s'] * len(skus))
                cursor.execute(f"""
                    SELECT sku, issue_code, message, severity
                    FROM amazon_listing_issues
                    WHERE shop_id = %s AND sku IN ({placeholders})
                    ORDER BY id ASC
                """, (shop_id, *skus))
                issues = cursor.fetchall()

                issues_map = {}
                for iss in issues:
                    issues_map.setdefault(iss['sku'], []).append({
                        'issue_code': iss['issue_code'],
                        'message': iss['message'],
                        'severity': iss['severity']
                    })

                for r in rows:
                    r['issues'] = issues_map.get(r['sku'], [])

            # 附加 BSR 摘要（当前排名 + 相对昨日涨跌）
            if rows:
                attach_bsr_info(rows)

            return {
                "list": rows,
                "total": total,
                "page": page,
                "page_size": page_size
            }
    finally:
        conn.close()


def _get_listing_detail_from_db(shop_id, sku):
    """从数据库查询单个 Listing 详情（含子表）"""
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT * FROM amazon_listings
                WHERE shop_id = %s AND sku = %s AND is_deleted = 0
            """, (shop_id, sku))
            row = cursor.fetchone()

            if not row:
                return None

            cursor.execute("""
                SELECT sort_order, content, language_tag
                FROM amazon_listing_bullets
                WHERE shop_id = %s AND sku = %s
                ORDER BY sort_order ASC
            """, (shop_id, sku))
            row['bullets'] = cursor.fetchall()

            cursor.execute("""
                SELECT image_type, media_location, sort_order
                FROM amazon_listing_images
                WHERE shop_id = %s AND sku = %s
                ORDER BY sort_order ASC
            """, (shop_id, sku))
            row['images'] = cursor.fetchall()

            cursor.execute("""
                SELECT issue_code, message, severity
                FROM amazon_listing_issues
                WHERE shop_id = %s AND sku = %s
                ORDER BY id ASC
            """, (shop_id, sku))
            row['issues'] = cursor.fetchall()

            cursor.execute("""
                SELECT currency, audience, our_price, discounted_price, start_at, end_at
                FROM amazon_listing_offers
                WHERE shop_id = %s AND sku = %s
                ORDER BY id ASC
            """, (shop_id, sku))
            row['offers'] = cursor.fetchall()

            # 附加 BSR 摘要
            attach_bsr_info([row])

            return row
    finally:
        conn.close()


def _iso_to_datetime(iso_str):
    """将 ISO 8601 时间字符串转为 MySQL DATETIME 格式"""
    if not iso_str:
        return None
    if isinstance(iso_str, str):
        iso_str = iso_str.replace('Z', '')
        if '+' in iso_str:
            iso_str = iso_str.split('+')[0]
        if '.' in iso_str:
            iso_str = iso_str.split('.')[0]
    return iso_str
