"""BSR 采集任务清单与结果写入。"""
import json
from datetime import datetime, date
from core.database import get_db_connection
from services.listings.bsr import _REGION_BY_MARKETPLACE, _get_sales_domain


def get_bsr_asin_list(query_args):
    """
    获取需要抓取 BSR 的 ASIN 列表
    数据来源: amazon_listings（未删除、有 ASIN）关联 amazon_shops（启用）
    查询参数（可选）:
        only_pending - 1 时只返回今天还未抓取过的 ASIN

    过滤规则:
        - 有库存: amazon_inventory.fulfillable_quantity > 0
        - 7天内有销量: report_sku_sales 最新报表日期的 sales_7d > 0
    """
    only_pending = query_args.get('only_pending', '0').strip() in ('1', 'true', 'True')
    today = date.today().strftime('%Y-%m-%d')

    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            sql = """
                SELECT l.asin, l.sku, l.shop_id, l.marketplace_id, s.region
                FROM amazon_listings l
                JOIN amazon_shops s ON s.id = l.shop_id AND s.status = 1 AND BINARY s.marketplace_id=BINARY l.marketplace_id
                    AND BINARY s.seller_id=BINARY l.seller_id
                WHERE l.is_deleted = 0
                  AND l.asin IS NOT NULL AND TRIM(l.asin) != ''
                  -- 有库存
                  AND EXISTS (
                      SELECT 1 FROM v_inventory_current inv
                      WHERE inv.shop_id = l.shop_id
                        AND BINARY inv.seller_sku = BINARY l.sku
                        AND BINARY inv.marketplace_id = BINARY l.marketplace_id AND BINARY inv.asin = BINARY l.asin
                        AND inv.missing_since IS NULL AND inv.fulfillable_quantity > 0
                  )
                  -- 7天内有销量（取该 SKU 最新报表日期的 sales_7d）
                  AND EXISTS (
                      SELECT 1 FROM report_sku_sales rs
                      WHERE rs.shop_id = l.shop_id
                        AND rs.sku = l.sku COLLATE utf8mb4_unicode_ci
                        AND rs.sales_7d > 0
                        AND rs.report_date = (
                            SELECT MAX(rs2.report_date) FROM report_sku_sales rs2
                            WHERE rs2.shop_id = rs.shop_id
                              AND rs2.sku = rs.sku COLLATE utf8mb4_unicode_ci
                        )
                  )
                GROUP BY l.asin, l.marketplace_id, l.shop_id, l.sku, s.region
                ORDER BY l.asin
            """
            cursor.execute(sql)
            rows = cursor.fetchall()

            scraped_asins = set()
            if only_pending and rows:
                asins = [r['asin'] for r in rows]
                placeholders = ','.join(['%s'] * len(asins))
                cursor.execute(
                    f"SELECT DISTINCT asin, marketplace_id FROM asin_bsr_records "
                    f"WHERE record_date = %s AND asin IN ({placeholders})",
                    [today] + asins
                )
                for r in cursor.fetchall():
                    scraped_asins.add((r['asin'], r['marketplace_id']))

        data = []
        for row in rows:
            asin = row['asin']
            marketplace_id = row['marketplace_id']
            if not _get_sales_domain(marketplace_id):
                continue
            if only_pending and (asin, marketplace_id) in scraped_asins:
                continue
            data.append({
                "asin": asin,
                "sku": row['sku'],
                "shop_id": row['shop_id'],
                "marketplace_id": marketplace_id,
                "region": row['region'] or _REGION_BY_MARKETPLACE.get(marketplace_id, 'na'),
                "sales_domain": _get_sales_domain(marketplace_id),
                "url": f"https://{_get_sales_domain(marketplace_id)}/dp/{asin}",
            })

        return ({
            "status": "success",
            "data": data,
            "count": len(data)
        })
    except Exception as e:
        print(f"[BSR] 获取 ASIN 列表异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500
    finally:
        conn.close()


def push_bsr_reports(read_json):
    """
    接收爬虫推送的 BSR 抓取结果
    请求体:
        record_date   - 数据归属日期 YYYY-MM-DD（默认今天）
        records       - 数组，每项:
            {
              asin,                   必填
              marketplace_id          可选（默认 ATVPDKIKX0DER）
              bsr_rank                可选，整数
              bsr_category            可选，主类目名
              bsr_categories          可选，[{rank, category}, ...]
              price                   可选，数字
              currency                可选，如 USD
              status                  可选，'ok'/'failed'（默认 ok）
              error_msg               可选
              fetched_at              可选，YYYY-MM-DD HH:MM:SS（默认当前时间）
              sku / shop_id           可选，冗余记录
            }
    """
    try:
        data = read_json() or {}
        record_date = (data.get('record_date') or date.today().strftime('%Y-%m-%d')).strip()
        records = data.get('records')
        if not isinstance(records, list) or not records:
            return ({"status": "error", "message": "缺少必填字段: records（必须为数组）"}), 400

        try:
            datetime.strptime(record_date, '%Y-%m-%d')
        except ValueError:
            return ({"status": "error", "message": "record_date 格式必须为 YYYY-MM-DD"}), 400

        default_marketplace = data.get('marketplace_id', 'ATVPDKIKX0DER')
        now_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                saved = 0
                errors = []
                for item in records:
                    if not isinstance(item, dict):
                        errors.append({"asin": None, "error": "记录必须是对象"})
                        continue
                    asin = (item.get('asin') or '').strip().upper()
                    if not asin:
                        errors.append({"asin": None, "error": "缺少必填字段: asin"})
                        continue

                    marketplace_id = (item.get('marketplace_id') or default_marketplace or 'ATVPDKIKX0DER')
                    if not _get_sales_domain(marketplace_id):
                        errors.append({"asin": asin, "error": "未知的排名站点"})
                        continue
                    bsr_rank = item.get('bsr_rank')
                    if bsr_rank is not None:
                        try:
                            bsr_rank = int(bsr_rank)
                        except (ValueError, TypeError):
                            bsr_rank = None
                    price = item.get('price')
                    if price is not None:
                        try:
                            price = float(price)
                        except (ValueError, TypeError):
                            price = None

                    bsr_categories = item.get('bsr_categories') or []
                    bsr_categories_json = None
                    if bsr_categories and isinstance(bsr_categories, list):
                        bsr_categories_json = json.dumps(bsr_categories, ensure_ascii=False)

                    status = (item.get('status') or 'ok').strip()
                    if status not in ('ok', 'failed'):
                        status = 'ok'
                    error_msg = (item.get('error_msg') or '')
                    if error_msg:
                        error_msg = str(error_msg)[:500]

                    fetched_at = (item.get('fetched_at') or now_str)
                    raw_json = json.dumps(item, ensure_ascii=False)[:20000]

                    sku = (item.get('sku') or '').strip() or None
                    shop_id = item.get('shop_id')
                    if shop_id is not None:
                        try:
                            shop_id = int(shop_id)
                        except (ValueError, TypeError):
                            shop_id = None

                    cursor.execute("""
                        INSERT INTO asin_bsr_records (
                            asin, sku, shop_id, marketplace_id, region, sales_domain,
                            record_date, bsr_rank, bsr_category, bsr_categories_json,
                            price, currency, status, error_msg, raw_json, fetched_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON DUPLICATE KEY UPDATE
                            sku = VALUES(sku),
                            shop_id = VALUES(shop_id),
                            region = VALUES(region),
                            sales_domain = VALUES(sales_domain),
                            bsr_rank = VALUES(bsr_rank),
                            bsr_category = VALUES(bsr_category),
                            bsr_categories_json = VALUES(bsr_categories_json),
                            price = VALUES(price),
                            currency = VALUES(currency),
                            status = VALUES(status),
                            error_msg = VALUES(error_msg),
                            raw_json = VALUES(raw_json),
                            fetched_at = VALUES(fetched_at),
                            updated_at = NOW()
                    """, (
                        asin,
                        sku,
                        shop_id,
                        marketplace_id,
                        item.get('region') or _REGION_BY_MARKETPLACE.get(marketplace_id, 'na'),
                        _get_sales_domain(marketplace_id),
                        record_date,
                        bsr_rank,
                        (item.get('bsr_category') or '')[:255] or None,
                        bsr_categories_json,
                        price,
                        (item.get('currency') or '')[:8] or None,
                        status,
                        error_msg or None,
                        raw_json,
                        fetched_at,
                    ))
                    saved += 1
                conn.commit()
        finally:
            conn.close()

        msg = f"成功写入 {saved} 条 BSR 记录"
        if errors:
            msg += f"，{len(errors)} 条无效被跳过"
        return ({
            "status": "success",
            "message": msg,
            "data": {"saved": saved, "skipped": len(errors), "errors": errors[:20]}
        })
    except Exception as e:
        print(f"[BSR] 推送结果异常: {str(e)}")
        return ({"status": "error", "message": str(e)}), 500
