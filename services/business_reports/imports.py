"""广告支出及退款导入。"""
from core.database import get_db_connection


def import_ad_spend(read_json):
    """
    导入广告费明细

    简介: 批量上传广告花费数据到 amazon_ad_spend 表，支持单条或数组。

    请求体 (JSON):
        records: [ { shop_id, date, ad_spend, campaign_id?, asin?, clicks?, ... }, ... ]
    """
    try:
        data = read_json() or {}
        records = data.get('records', [])
        if not records:
            return ({"status": "error", "message": "records 不能为空"}), 400
        if isinstance(records, dict):
            records = [records]

        conn = get_db_connection()
        inserted = 0
        updated = 0
        errors = []
        try:
            with conn.cursor() as cursor:
                for rec in records:
                    required = ['shop_id', 'date', 'ad_spend']
                    missing = [r for r in required if r not in rec]
                    if missing:
                        errors.append({"record": rec, "error": f"缺少 {', '.join(missing)}"})
                        continue

                    orders_7d = rec.get('orders_7d')
                    if orders_7d is None:
                        orders_7d = rec.get('orders', 0)
                    orders_30d = rec.get('orders_30d', 0)
                    sales_7d = rec.get('sales_7d')
                    if sales_7d is None:
                        sales_7d = rec.get('sales', 0)
                    sales_30d = rec.get('sales_30d', 0)

                    cursor.execute("""
                        INSERT INTO amazon_ad_spend (
                            shop_id, date, campaign_id, campaign_name, ad_group_id, ad_group_name,
                            asin, sku, currency,
                            ad_spend, clicks, impressions, orders_7d, orders_30d, sales_7d, sales_30d
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON DUPLICATE KEY UPDATE
                            ad_spend = VALUES(ad_spend),
                            clicks = VALUES(clicks),
                            impressions = VALUES(impressions),
                            orders_7d = VALUES(orders_7d),
                            orders_30d = VALUES(orders_30d),
                            sales_7d = VALUES(sales_7d),
                            sales_30d = VALUES(sales_30d),
                            campaign_name = VALUES(campaign_name),
                            ad_group_id = VALUES(ad_group_id),
                            ad_group_name = VALUES(ad_group_name),
                            sku = VALUES(sku),
                            currency = VALUES(currency),
                            updated_at = NOW()
                    """, (
                        rec['shop_id'], rec['date'],
                        rec.get('campaign_id', ''), rec.get('campaign_name', ''),
                        rec.get('ad_group_id', ''), rec.get('ad_group_name', ''),
                        rec.get('asin', ''), rec.get('sku', ''),
                        rec.get('currency', 'USD'),
                        rec['ad_spend'], rec.get('clicks', 0), rec.get('impressions', 0),
                        orders_7d, orders_30d, sales_7d, sales_30d,
                    ))
                    if cursor.rowcount == 1:
                        inserted += 1
                    else:
                        updated += 1
            conn.commit()
            return ({
                "status": "success",
                "data": {"inserted": inserted, "updated": updated, "errors": errors},
            })
        except Exception as e:
            conn.rollback()
            raise
        finally:
            conn.close()
    except Exception as e:
        print(f"[import_ad_spend] error: {e}")
        return ({"status": "error", "message": str(e)}), 500


def import_refund_records(read_json):
    """
    导入退款明细

    简介: 批量上传退款记录到 amazon_refund_records 表，支持单条或数组。

    请求体 (JSON):
        records: [ { shop_id, amazon_order_id, refund_date, refund_amount, ... }, ... ]
    """
    try:
        data = read_json() or {}
        records = data.get('records', [])
        if not records:
            return ({"status": "error", "message": "records 不能为空"}), 400
        if isinstance(records, dict):
            records = [records]

        conn = get_db_connection()
        inserted = 0
        updated = 0
        errors = []
        try:
            with conn.cursor() as cursor:
                for rec in records:
                    required = ['shop_id', 'amazon_order_id', 'refund_date', 'refund_amount']
                    missing = [r for r in required if r not in rec]
                    if missing:
                        errors.append({"record": rec, "error": f"缺少 {', '.join(missing)}"})
                        continue

                    cursor.execute("""
                        INSERT INTO amazon_refund_records (
                            shop_id, amazon_order_id, order_item_id, asin, sku,
                            refund_date, refund_amount, refund_quantity, refund_reason
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON DUPLICATE KEY UPDATE
                            refund_amount = VALUES(refund_amount),
                            refund_quantity = VALUES(refund_quantity),
                            refund_reason = VALUES(refund_reason),
                            asin = VALUES(asin),
                            sku = VALUES(sku),
                            updated_at = NOW()
                    """, (
                        rec['shop_id'], rec['amazon_order_id'],
                        rec.get('order_item_id', ''), rec.get('asin', ''), rec.get('sku', ''),
                        rec['refund_date'], rec['refund_amount'],
                        rec.get('refund_quantity', 0), rec.get('refund_reason', ''),
                    ))
                    if cursor.rowcount == 1:
                        inserted += 1
                    else:
                        updated += 1
            conn.commit()
            return ({
                "status": "success",
                "data": {"inserted": inserted, "updated": updated, "errors": errors},
            })
        except Exception as e:
            conn.rollback()
            raise
        finally:
            conn.close()
    except Exception as e:
        print(f"[import_refund_records] error: {e}")
        return ({"status": "error", "message": str(e)}), 500
