"""选品批次、趋势与导入导出。"""
from core.database import get_db_connection
from services.permissions.shop_scope import current as shop_scope
import csv
import io
from datetime import datetime
from services.products.spreadsheet import HEADER_MAP, ALL_COLUMNS, PERCENT_FIELDS_RAW, PERCENT_FIELDS_DECIMAL, _parse_file_rows, _map_row, _save_image_bytes


# 最新一条 per ASIN 的子查询条件，多处复用
LATEST_PER_ASIN = """
    id = (SELECT MAX(id) FROM product_board t2 WHERE t2.asin = product_board.asin)
"""


def import_product_board(read_json, uploads):
    print(f"[Product Board] ====== 开始导入 ======", flush=True)
    inserted = 0
    skipped = 0
    errors = []

    try:
        image_map = {}
        if 'file' in uploads:
            print("[Product Board] 检测到文件上传，开始解析...", flush=True)
            rows, image_map, err = _parse_file_rows(uploads['file'])
            if err:
                return ({"status": "error", "message": err}), 400
        else:
            body = read_json() or {}
            rows = body.get('data', [])
            if not rows:
                return ({"status": "error", "message": "请上传文件或传入 data 数组"}), 400

        if not rows:
            return ({"status": "error", "message": "无数据"}), 400

        conn = get_db_connection()
        image_saved = 0
        asins_got_image = set()
        updated = 0
        try:
            with conn.cursor() as cursor:
                # 预取所有已有本地图片的 ASIN → image_url
                existing_images = {}
                cursor.execute("""
                    SELECT asin, image_url FROM product_board
                    WHERE image_url IS NOT NULL AND image_url != '' AND image_url LIKE '%%/static/product_board/%%'
                """)
                for r in cursor.fetchall():
                    if r['asin'] not in existing_images:
                        existing_images[r['asin']] = r['image_url']

                # 预取已上架的 ASIN
                cursor.execute("SELECT DISTINCT asin FROM product_board WHERE is_listed = 1")
                listed_asins = {r['asin'] for r in cursor.fetchall()}

                # 预取今日已有数据的 ASIN → id，用于同日期覆盖
                cursor.execute("""
                    SELECT asin, id FROM product_board
                    WHERE DATE(created_at) = CURDATE()
                """)
                today_ids = {r['asin']: r['id'] for r in cursor.fetchall()}

                for i, row in enumerate(rows):
                    mapped = _map_row(row)
                    asin = mapped.get('asin')
                    if not asin:
                        skipped += 1
                        continue

                    # 供应商参考 / 竞品链接参考：非链接则置空
                    for link_field in ('supplier_reference', 'competitor_link_reference'):
                        val = mapped.get(link_field, '')
                        if val and not str(val).lower().startswith(('http://', 'https://')):
                            mapped[link_field] = ''

                    # 图片：已有 URL → 复用；没有 → 从 Excel 提取
                    if asin in existing_images:
                        mapped['image_url'] = existing_images[asin]
                    elif i in image_map and image_map[i]:
                        local_url = _save_image_bytes(asin, image_map[i])
                        if local_url:
                            mapped['image_url'] = local_url
                            image_saved += 1
                            asins_got_image.add(asin)
                            existing_images[asin] = local_url

                    # 上架状态：新数据继承老数据的上架状态
                    if asin in listed_asins:
                        mapped['is_listed'] = 1

                    # 同日期覆盖：今日已有该 ASIN → UPDATE；否则 INSERT
                    columns = [k for k in mapped.keys() if k in ALL_COLUMNS]
                    if asin in today_ids:
                        set_clause = ', '.join([f"{c} = %s" for c in columns])
                        sql = f"UPDATE product_board SET {set_clause} WHERE id = %s"
                        cursor.execute(sql, [mapped[c] for c in columns] + [today_ids[asin]])
                        updated += 1
                    else:
                        placeholders = ', '.join(['%s'] * len(columns))
                        sql = f"INSERT INTO product_board ({', '.join(columns)}) VALUES ({placeholders})"
                        cursor.execute(sql, [mapped[c] for c in columns])
                        inserted += 1

                # 新图片：补全该 ASIN 历史行中空的 image_url
                for asin in asins_got_image:
                    cursor.execute("""
                        UPDATE product_board SET image_url = %s
                        WHERE asin = %s AND (image_url IS NULL OR image_url = '')
                    """, (existing_images[asin], asin))

                conn.commit()
        finally:
            conn.close()

        return ({
            "status": "success",
            "message": f"导入完成：新增 {inserted} 条，更新 {updated} 条，保存图片 {image_saved} 张，跳过 {skipped} 条",
            "data": {"inserted": inserted, "updated": updated, "image_saved": image_saved, "skipped": skipped, "errors": errors[:20]}
        })

    except Exception as e:
        print(f"[Product Board] 导入异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def list_product_board(query_args):
    try:
        keyword = query_args.get('keyword', '').strip() or None
        amazon_status = query_args.get('amazon_status', '').strip() or None
        min_sales = query_args.get('min_sales', '').strip() or None
        min_margin = query_args.get('min_margin', '').strip() or None
        is_listed = query_args.get('is_listed', '').strip() or None
        is_new_product = query_args.get('is_new_product', '').strip() or None
        all_batch = query_args.get('all_batch', '').strip().lower() in ('true', '1')
        sort_by = query_args.get('sort_by', 'sales_30d')
        sort_dir = query_args.get('sort_dir', 'desc')
        try:
            page = int(query_args.get('page', 1))
        except (TypeError, ValueError):
            page = 1
        try:
            page_size = int(query_args.get('page_size', 20))
        except (TypeError, ValueError):
            page_size = 20

        if page < 1:
            page = 1
        if page_size < 1 or page_size > 500:
            page_size = 20

        allowed_sort = ALL_COLUMNS + ['id', 'created_at']
        if sort_by not in allowed_sort:
            sort_by = 'sales_30d'
        sort_dir = 'DESC' if sort_dir.lower() == 'desc' else 'ASC'

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT MAX(DATE(created_at)) as latest_date FROM product_board")
                latest_row = cursor.fetchone()
                latest_date = latest_row['latest_date'] if latest_row else None
                latest_date_str = str(latest_date) if latest_date else None

                conditions = [LATEST_PER_ASIN]
                params = []

                if not all_batch and latest_date:
                    conditions.append("DATE(created_at) = %s")
                    params.append(latest_date_str)

                if keyword:
                    conditions.append("(asin LIKE %s OR product_name_cn LIKE %s)")
                    like = f"%{keyword}%"
                    params.extend([like, like])

                if amazon_status:
                    conditions.append("amazon_status = %s")
                    params.append(amazon_status)

                if min_sales:
                    try:
                        min_sales_num = int(min_sales)
                    except ValueError:
                        min_sales_num = None
                    if min_sales_num is not None:
                        conditions.append("sales_30d >= %s")
                        params.append(min_sales_num)

                if min_margin:
                    try:
                        min_margin_num = float(min_margin)
                    except ValueError:
                        min_margin_num = None
                    if min_margin_num is not None:
                        conditions.append("profit_margin_30d >= %s")
                        params.append(min_margin_num)

                if is_listed is not None:
                    conditions.append("is_listed = %s")
                    params.append(1 if is_listed.lower() in ('true', '1') else 0)

                new_product_expr = (
                    "dev_time != '' AND STR_TO_DATE(dev_time, '%%Y-%%m-%%d') IS NOT NULL "
                    "AND DATEDIFF(CURDATE(), STR_TO_DATE(dev_time, '%%Y-%%m-%%d')) BETWEEN 0 AND 90"
                )

                if is_new_product is not None:
                    is_new = is_new_product.lower() in ('true', '1')
                    if is_new:
                        conditions.append(f"({new_product_expr})")
                    else:
                        conditions.append(f"NOT ({new_product_expr})")

                where_clause = " AND ".join(conditions)

                cursor.execute(
                    f"SELECT COUNT(*) as total FROM product_board WHERE {where_clause}",
                    tuple(params)
                )
                total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                if latest_date_str:
                    cursor.execute(f"""
                        SELECT *, ({new_product_expr}) AS is_new_product,
                        (DATE(created_at) = %s) AS is_latest_batch
                        FROM product_board
                        WHERE {where_clause}
                        ORDER BY {sort_by} {sort_dir}
                        LIMIT %s OFFSET %s
                    """, tuple([latest_date_str] + params + [page_size, offset]))
                else:
                    cursor.execute(f"""
                        SELECT *, ({new_product_expr}) AS is_new_product
                        FROM product_board
                        WHERE {where_clause}
                        ORDER BY {sort_by} {sort_dir}
                        LIMIT %s OFFSET %s
                    """, tuple(params + [page_size, offset]))

                rows = cursor.fetchall()
                for row in rows:
                    row['is_new_product'] = bool(row['is_new_product'])
                    if 'is_latest_batch' in row:
                        row['is_latest_batch'] = bool(row['is_latest_batch'])
                    else:
                        row['is_latest_batch'] = True

                return ({
                    "status": "success",
                    "data": {
                        "list": rows,
                        "total": total,
                        "page": page,
                        "page_size": page_size,
                        "latest_batch_date": latest_date_str
                    }
                })
        finally:
            conn.close()

    except Exception as e:
        print(f"[Product Board] 查询异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def product_board_trend(query_args):
    try:
        asins_raw = query_args.get('asins', '').strip()
        if not asins_raw:
            return ({"status": "error", "message": "asins 不能为空（逗号分隔）"}), 400

        asins = [a.strip() for a in asins_raw.split(',') if a.strip()]

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                placeholders = ','.join(['%s'] * len(asins))
                cursor.execute(f"""
                    SELECT pb.*, p.product_name as system_product_name
                    FROM product_board pb
                    LEFT JOIN (SELECT asin,MIN(product_name) product_name FROM product_sales
                        WHERE {shop_scope().condition('shop_id')} GROUP BY asin HAVING COUNT(DISTINCT id)=1
                    ) p ON BINARY pb.asin=BINARY p.asin
                    WHERE pb.asin IN ({placeholders})
                    ORDER BY pb.asin, pb.created_at ASC
                """, tuple(asins))
                rows = cursor.fetchall()

                grouped = {}
                for r in rows:
                    asin = r['asin']
                    if asin not in grouped:
                        grouped[asin] = {
                            'asin': asin,
                            'product_name_cn': r['product_name_cn'],
                            'system_product_name': r.get('system_product_name'),
                            'image_url': r['image_url'],
                            'data_points': []
                        }
                    bt = r['created_at']
                    grouped[asin]['data_points'].append({
                        'id': r['id'],
                        'created_at': bt.strftime('%Y-%m-%d %H:%M:%S') if hasattr(bt, 'strftime') else str(bt),
                        'selling_price_usd': r['selling_price_usd'],
                        'sales_1d': r['sales_1d'],
                        'sales_3d': r['sales_3d'],
                        'sales_7d': r['sales_7d'],
                        'sales_14d': r['sales_14d'],
                        'sales_30d': r['sales_30d'],
                        'gross_profit_30d_usd': r['gross_profit_30d_usd'],
                        'profit_margin_30d': r['profit_margin_30d'],
                        'refund_rate_30d': r['refund_rate_30d'],
                        'ad_spend_30d': r['ad_spend_30d'],
                        'rating': r['rating'],
                        'amazon_status': r['amazon_status'],
                    })

                return ({
                    "status": "success",
                    "data": {
                        "products": list(grouped.values()),
                        "asins": asins
                    }
                })
        finally:
            conn.close()
    except Exception as e:
        print(f"[Product Board] 趋势查询异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def get_product_board_detail(product_id):
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT * FROM product_board WHERE id = %s", (product_id,))
                row = cursor.fetchone()
                if not row:
                    return ({"status": "error", "message": "记录不存在"}), 404
                return ({"status": "success", "data": row})
        finally:
            conn.close()
    except Exception as e:
        print(f"[Product Board] 详情异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def delete_product_board(product_id):
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("DELETE FROM product_board WHERE id = %s", (product_id,))
                conn.commit()
                if cursor.rowcount == 0:
                    return ({"status": "error", "message": "记录不存在"}), 404
                return ({"status": "success", "message": "删除成功"})
        finally:
            conn.close()
    except Exception as e:
        print(f"[Product Board] 删除异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def batch_delete_product_board(read_json):
    try:
        data = read_json() or {}
        ids = data.get('ids', [])
        if not ids:
            return ({"status": "error", "message": "ids 不能为空"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                placeholders = ','.join(['%s'] * len(ids))
                cursor.execute(f"DELETE FROM product_board WHERE id IN ({placeholders})", tuple(ids))
                conn.commit()
                return ({
                    "status": "success",
                    "message": f"已删除 {cursor.rowcount} 条",
                    "data": {"deleted": cursor.rowcount}
                })
        finally:
            conn.close()
    except Exception as e:
        print(f"[Product Board] 批量删除异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def toggle_listed(read_json):
    try:
        data = read_json() or {}
        asin = (data.get('asin') or '').strip()
        is_listed = data.get('is_listed', None)

        if not asin:
            return ({"status": "error", "message": "asin 不能为空"}), 400
        if is_listed is None:
            return ({"status": "error", "message": "is_listed 不能为空"}), 400

        is_listed = 1 if is_listed else 0

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("UPDATE product_board SET is_listed = %s WHERE asin = %s", (is_listed, asin))
                conn.commit()
                return ({
                    "status": "success",
                    "message": f"已{'上架' if is_listed else '取消上架'} {asin}，更新 {cursor.rowcount} 条记录",
                    "data": {"asin": asin, "is_listed": bool(is_listed), "updated_rows": cursor.rowcount}
                })
        finally:
            conn.close()
    except Exception as e:
        print(f"[Product Board] 切换上架状态异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def product_board_stats():
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                # 基于最新 per-ASIN 数据统计
                cursor.execute(f"""
                    SELECT
                        COUNT(*) as total,
                        AVG(selling_price_usd) as avg_price,
                        AVG(profit_margin_30d) as avg_margin_30d,
                        SUM(sales_30d) as total_sales_30d,
                        SUM(gross_profit_30d_usd) as total_profit_30d,
                        AVG(rating) as avg_rating,
                        SUM(ad_spend_30d) as total_ad_spend_30d
                    FROM product_board WHERE {LATEST_PER_ASIN}
                """)
                summary = cursor.fetchone()

                cursor.execute(f"""
                    SELECT amazon_status, COUNT(*) as cnt, SUM(sales_30d) as total_sales
                    FROM product_board WHERE {LATEST_PER_ASIN}
                    GROUP BY amazon_status ORDER BY cnt DESC
                """)
                by_status = cursor.fetchall()

                return ({
                    "status": "success",
                    "data": {
                        "summary": summary,
                        "by_status": by_status
                    }
                })
        finally:
            conn.close()
    except Exception as e:
        print(f"[Product Board] 统计异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def export_product_board(query_args):
    try:
        keyword = query_args.get('keyword', '').strip() or None

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                conditions = [LATEST_PER_ASIN]
                params = []

                if keyword:
                    conditions.append("(asin LIKE %s OR product_name_cn LIKE %s)")
                    like = f"%{keyword}%"
                    params.extend([like, like])

                where_clause = " AND ".join(conditions)
                cursor.execute(f"SELECT * FROM product_board WHERE {where_clause} ORDER BY sales_30d DESC", tuple(params))
                rows = cursor.fetchall()
        finally:
            conn.close()

        if not rows:
            return ({"status": "error", "message": "无数据可导出"}), 400

        output = io.StringIO()
        output.write('﻿')
        writer = csv.writer(output)

        col_labels = ['asin', '产品中文名称', '图片', '销售链接', 'AMZ状态', '评分',
                      '售价(USD)', '促销价(USD)', '建议售价(29%)', '采购成本(RMB)',
                      '1天销量', '3天销量', '7天销量', '14天销量', '30天销量',
                      '7天毛利(USD)', '30天毛利(USD)', '7天毛利率', '30天毛利率',
                      '30天退款率', '60天退款率', '当月acos', '当月tacos',
                      '昨日广告费', '当月广告费', '近30天广告费',
                      '产品开发时间', '第一次到货时间', '最早到货时间', 'FBA到货时间',
                      '供应商参考', '竞品链接参考', '导入时间']
        writer.writerow(col_labels)

        col_keys = list(HEADER_MAP.keys())
        for row in rows:
            line = []
            for key in col_keys:
                val = row.get(HEADER_MAP[key], '')
                if val is None:
                    val = ''
                col = HEADER_MAP[key]
                if col in PERCENT_FIELDS_RAW and val != '':
                    val = f"{float(val):.2f}%"
                elif col in PERCENT_FIELDS_DECIMAL and val != '':
                    val = f"{float(val) * 100:.2f}%"
                line.append(val)
            ct = row.get('created_at')
            line.append(ct.strftime('%Y-%m-%d %H:%M:%S') if ct else '')
            writer.writerow(line)

        output.seek(0)
        date_str = datetime.now().strftime('%Y%m%d')
        return output.getvalue(), 200, {
            "Content-Type": "text/csv; charset=utf-8",'Content-Disposition': f'attachment; filename="product_board_{date_str}.csv"'}
    except Exception as e:
        print(f"[Product Board] 导出异常: {e}")
        return ({"status": "error", "message": str(e)}), 500
