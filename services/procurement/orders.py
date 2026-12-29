"""采购单及商品明细。"""
import uuid
from datetime import datetime
from decimal import Decimal
from core.database import get_db_connection
from services.accounting.entries import sync_expense


# ============================================================
# 常量
# ============================================================
PURCHASE_ORDER_STATUS_INITIAL = 0    # 初始状态（草稿）


PURCHASE_ORDER_STATUS_COMPLETED = 2  # 最终状态（已完成）


def _generate_order_no():
    """生成进货单号：PO + 年月日 + 4位随机数"""
    date_str = datetime.now().strftime('%Y%m%d')
    random_suffix = str(uuid.uuid4().int % 10000).zfill(4)
    return f"PO{date_str}{random_suffix}"


def list_purchase_orders(query_args):
    """查询进货单列表（支持分页、按供应商筛选）"""
    try:
        supplier_id = query_args.get('supplier_id', '').strip() or None
        status = query_args.get('status', '').strip() or None
        keyword = query_args.get('keyword', '').strip() or None
        page = int(query_args.get('page', 1))
        page_size = int(query_args.get('page_size', 20))

        if page < 1:
            page = 1
        if page_size < 1 or page_size > 500:
            page_size = 20

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                conditions = ["1=1"]
                params = []

                if supplier_id:
                    conditions.append("po.supplier_id = %s")
                    params.append(int(supplier_id))

                if status is not None:
                    conditions.append("po.status = %s")
                    params.append(int(status))

                if keyword:
                    conditions.append("(po.order_no LIKE %s OR s.name LIKE %s)")
                    like_val = f"%{keyword}%"
                    params.extend([like_val, like_val])

                where_clause = " AND ".join(conditions)

                cursor.execute(f"""
                    SELECT COUNT(*) as total FROM purchase_orders po
                    LEFT JOIN suppliers s ON po.supplier_id = s.id
                    WHERE {where_clause}
                """, tuple(params))
                total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                cursor.execute(f"""
                    SELECT po.id, po.order_no, po.supplier_id, s.name as supplier_name,
                           po.product_amount, po.shipping_amount, po.misc_amount, po.total_amount,
                           po.status, po.remark, po.created_at, po.updated_at
                    FROM purchase_orders po
                    LEFT JOIN suppliers s ON po.supplier_id = s.id
                    WHERE {where_clause}
                    ORDER BY po.id DESC
                    LIMIT %s OFFSET %s
                """, tuple(params + [page_size, offset]))
                rows = cursor.fetchall()

                # 批量附加明细（SKU + 中文名 + 数量）
                if rows:
                    order_ids = [row['id'] for row in rows]
                    placeholders2 = ', '.join(['%s'] * len(order_ids))
                    cursor.execute(f"""
                        SELECT poi.order_id, poi.seller_sku, poi.quantity,
                               COALESCE(p.product_name, p.declare_name_cn, '') as product_name
                        FROM purchase_order_items poi
                        LEFT JOIN products p ON poi.seller_sku = p.seller_sku
                        WHERE poi.order_id IN ({placeholders2})
                    """, tuple(order_ids))
                    items_map = {}
                    for item in cursor.fetchall():
                        items_map.setdefault(item['order_id'], []).append({
                            'seller_sku': item['seller_sku'],
                            'product_name': item['product_name'],
                            'quantity': item['quantity'],
                        })
                    for row in rows:
                        row['items'] = items_map.get(row['id'], [])

                return ({
                    "status": "success",
                    "data": {"list": rows, "total": total, "page": page, "page_size": page_size}
                })
        finally:
            conn.close()

    except Exception as e:
        print(f"[PurchaseOrders] 查询异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def get_purchase_order(order_id):
    """查询单个进货单详情（含明细）"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT po.id, po.order_no, po.supplier_id, s.name as supplier_name,
                           po.product_amount, po.shipping_amount, po.misc_amount, po.total_amount,
                           po.status, po.remark, po.created_at, po.updated_at
                    FROM purchase_orders po
                    LEFT JOIN suppliers s ON po.supplier_id = s.id
                    WHERE po.id = %s
                """, (order_id,))
                order = cursor.fetchone()

                if not order:
                    return ({"status": "error", "message": "进货单不存在"}), 404

                cursor.execute("""
                    SELECT id, seller_sku, quantity, unit_price, total_price, remark
                    FROM purchase_order_items
                    WHERE order_id = %s
                """, (order_id,))
                order['items'] = cursor.fetchall()

                return ({"status": "success", "data": order})
        finally:
            conn.close()

    except Exception as e:
        print(f"[PurchaseOrders] 查询详情异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def create_purchase_order(read_json):
    """创建进货单（含明细）"""
    try:
        data = read_json() or {}
        supplier_id = data.get('supplier_id')
        items = data.get('items', [])

        if not supplier_id:
            return ({"status": "error", "message": "供应商ID不能为空"}), 400

        if not items or not isinstance(items, list):
            return ({"status": "error", "message": "进货明细不能为空"}), 400

        product_amount = Decimal('0')
        for item in items:
            if not item.get('seller_sku', '').strip():
                return ({"status": "error", "message": "进货明细的 Seller SKU 不能为空"}), 400
            qty = int(item.get('quantity', 0))
            price = Decimal(str(item.get('unit_price', 0)))
            item['quantity'] = qty
            item['unit_price'] = float(price)
            item['total_price'] = float(price * qty)
            product_amount += Decimal(str(item['total_price']))

        shipping_amount = Decimal(str(data.get('shipping_amount', 0)))
        misc_amount = Decimal(str(data.get('misc_amount', 0)))
        total_amount = product_amount + shipping_amount + misc_amount

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                order_no = _generate_order_no()
                cursor.execute("""
                    INSERT INTO purchase_orders (order_no, supplier_id, product_amount, shipping_amount, misc_amount, total_amount, status, remark)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    order_no,
                    supplier_id,
                    float(product_amount),
                    float(shipping_amount),
                    float(misc_amount),
                    float(total_amount),
                    data.get('status', 0),
                    data.get('remark', '').strip() or None
                ))
                order_id = cursor.lastrowid

                for item in items:
                    cursor.execute("""
                        INSERT INTO purchase_order_items (order_id, seller_sku, quantity, unit_price, total_price, remark)
                        VALUES (%s, %s, %s, %s, %s, %s)
                    """, (
                        order_id,
                        item.get('seller_sku', '').strip() or None,
                        item['quantity'],
                        item['unit_price'],
                        item['total_price'],
                        item.get('remark', '').strip() or None
                    ))

                new_status = int(data.get("status") or 0)
                if new_status == PURCHASE_ORDER_STATUS_COMPLETED:
                    sync_expense(conn, "purchase_order", order_no, total_amount,
                                 new_status == PURCHASE_ORDER_STATUS_COMPLETED)
                conn.commit()

                return ({"status": "success", "message": "创建成功", "data": {"id": order_id, "order_no": order_no}})
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    except Exception as e:
        print(f"[PurchaseOrders] 创建异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def update_purchase_order(read_json, order_id):
    """更新进货单（含明细：先删后插）"""
    try:
        data = read_json() or {}
        supplier_id = data.get('supplier_id')
        items = data.get('items', [])

        if not supplier_id:
            return ({"status": "error", "message": "供应商ID不能为空"}), 400

        if not items or not isinstance(items, list):
            return ({"status": "error", "message": "进货明细不能为空"}), 400

        product_amount = Decimal('0')
        for item in items:
            if not item.get('seller_sku', '').strip():
                return ({"status": "error", "message": "进货明细的 Seller SKU 不能为空"}), 400
            qty = int(item.get('quantity', 0))
            price = Decimal(str(item.get('unit_price', 0)))
            item['quantity'] = qty
            item['unit_price'] = float(price)
            item['total_price'] = float(price * qty)
            product_amount += Decimal(str(item['total_price']))

        shipping_amount = Decimal(str(data.get('shipping_amount', 0)))
        misc_amount = Decimal(str(data.get('misc_amount', 0)))
        total_amount = product_amount + shipping_amount + misc_amount

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, order_no, status FROM purchase_orders WHERE id = %s FOR UPDATE", (order_id,))
                existing = cursor.fetchone()
                if not existing:
                    return ({"status": "error", "message": "进货单不存在"}), 404
                order_no = existing['order_no']

                cursor.execute("""
                    UPDATE purchase_orders
                    SET supplier_id=%s, product_amount=%s, shipping_amount=%s, misc_amount=%s, total_amount=%s, status=%s, remark=%s
                    WHERE id = %s
                """, (
                    supplier_id,
                    float(product_amount),
                    float(shipping_amount),
                    float(misc_amount),
                    float(total_amount),
                    data.get('status', 0),
                    data.get('remark', '').strip() or None,
                    order_id
                ))

                cursor.execute("DELETE FROM purchase_order_items WHERE order_id = %s", (order_id,))

                for item in items:
                    cursor.execute("""
                        INSERT INTO purchase_order_items (order_id, seller_sku, quantity, unit_price, total_price, remark)
                        VALUES (%s, %s, %s, %s, %s, %s)
                    """, (
                        order_id,
                        item.get('seller_sku', '').strip() or None,
                        item['quantity'],
                        item['unit_price'],
                        item['total_price'],
                        item.get('remark', '').strip() or None
                    ))

                new_status = int(data.get("status") or 0)
                if new_status == PURCHASE_ORDER_STATUS_COMPLETED or existing["status"] != new_status:
                    sync_expense(conn, "purchase_order", order_no, total_amount,
                                 new_status == PURCHASE_ORDER_STATUS_COMPLETED)
                conn.commit()

                return ({"status": "success", "message": "更新成功"})
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    except Exception as e:
        print(f"[PurchaseOrders] 更新异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def batch_update_purchase_order_status(read_json):
    """批量修改进货单状态"""
    try:
        data = read_json() or {}
        ids = data.get('ids', [])
        status = data.get('status')

        if not ids or not isinstance(ids, list):
            return ({"status": "error", "message": "请提供要修改的ID列表"}), 400
        if status is None:
            return ({"status": "error", "message": "请提供目标状态"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                placeholders = ', '.join(['%s'] * len(ids))
                int_ids = [int(i) for i in ids]
                new_status = int(status)

                sql = f"UPDATE purchase_orders SET status = %s WHERE id IN ({placeholders})"
                cursor.execute(sql, tuple([new_status] + int_ids))


                # 状态变更时同步支出记录
                cursor.execute(f"""
                    SELECT order_no, total_amount FROM purchase_orders WHERE id IN ({placeholders})
                """, tuple(int_ids))
                for row in cursor.fetchall():
                    sync_expense(conn, 'purchase_order', row['order_no'], row['total_amount'],
                                 new_status == PURCHASE_ORDER_STATUS_COMPLETED)
                conn.commit()

                return ({
                    "status": "success",
                    "message": f"成功更新 {cursor.rowcount} 条记录",
                    "data": {"affected": cursor.rowcount}
                })
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    except Exception as e:
        print(f"[PurchaseOrders] 批量更新状态异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def delete_purchase_order(order_id):
    """删除进货单（级联删除明细）"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("DELETE FROM purchase_orders WHERE id = %s", (order_id,))
                conn.commit()

                if cursor.rowcount == 0:
                    return ({"status": "error", "message": "进货单不存在"}), 404

                return ({"status": "success", "message": "删除成功"})
        finally:
            conn.close()

    except Exception as e:
        print(f"[PurchaseOrders] 删除异常: {e}")
        return ({"status": "error", "message": str(e)}), 500
