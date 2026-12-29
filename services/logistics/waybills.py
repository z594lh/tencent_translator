"""运单和头程数据维护。"""
from services.inbound.shipping import waybill_items
from core.database import get_db_connection
from services.accounting.entries import sync_expense
from services.logistics.imports import _parse_date


# ============================================================
# 常量
# ============================================================
WAYBILL_STATUS_INITIAL = 0    # 初始状态（草稿）


WAYBILL_STATUS_COMPLETED = 5  # 最终状态（已完成）


def _val_or_none(val, cast_type=None):
    """如果值为 None 或空字符串则返回 None，否则按类型转换"""
    if val is None or val == '':
        return None
    if cast_type is not None:
        return cast_type(val)
    return val


def list_waybills(query_args):
    """查询运单列表（支持分页、搜索）"""
    try:
        provider_id = query_args.get('provider_id', '').strip() or None
        status = query_args.get('status', '').strip() or None
        keyword = query_args.get('keyword', '').strip() or None
        waybill_no = query_args.get('waybill_no', '').strip() or None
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

                if provider_id:
                    conditions.append("wb.provider_id = %s")
                    params.append(int(provider_id))

                if status is not None:
                    conditions.append("wb.status = %s")
                    params.append(int(status))

                if waybill_no:
                    conditions.append("wb.waybill_no = %s")
                    params.append(waybill_no)

                if keyword:
                    conditions.append(
                        "(wb.waybill_no LIKE %s OR wb.shipment_id LIKE %s OR p.name LIKE %s OR wb.route_name LIKE %s)"
                    )
                    like_val = f"%{keyword}%"
                    params.extend([like_val, like_val, like_val, like_val])

                where_clause = " AND ".join(conditions)

                cursor.execute(f"""
                    SELECT COUNT(*) as total FROM logistics_waybills wb
                    LEFT JOIN logistics_providers p ON wb.provider_id = p.id
                    WHERE {where_clause}
                """, tuple(params))
                total = cursor.fetchone()['total']

                offset = (page - 1) * page_size
                cursor.execute(f"""
                    SELECT wb.id, wb.waybill_no, wb.provider_id, p.name as provider_name,
                           wb.shipment_id, wb.transport_type, wb.route_name,
                           wb.departure_port, wb.destination_port, wb.destination_warehouse,
                           wb.total_weight_kg, wb.total_volume_cbm, wb.total_cartons,
                           wb.freight_cost_cny, wb.tax_cost_cny, wb.misc_cost_cny,
                           wb.total_cost_cny, wb.cost_per_kg, wb.currency, wb.status,
                           wb.ship_date, wb.eta_date, wb.arrival_date, wb.delivery_date,
                           wb.tracking_url, wb.remark, wb.created_at, wb.updated_at
                    FROM logistics_waybills wb
                    LEFT JOIN logistics_providers p ON wb.provider_id = p.id
                    WHERE {where_clause}
                    ORDER BY wb.id DESC
                    LIMIT %s OFFSET %s
                """, tuple(params + [page_size, offset]))
                rows = cursor.fetchall()

                # 日期字段统一转 YYYY-MM-DD 字符串
                date_fields = ['ship_date', 'eta_date', 'arrival_date', 'delivery_date']
                for row in rows:
                    for f in date_fields:
                        val = row.get(f)
                        if val is not None:
                            row[f] = val.strftime('%Y-%m-%d') if hasattr(val, 'strftime') else str(val)[:10]

                # 批量附加货件明细（SKU + 中文名 + 数量）
                if rows:
                    shipment_ids = [row['shipment_id'] for row in rows if row['shipment_id']]
                    items = waybill_items(cursor, shipment_ids)
                    for row in rows:
                        row['items'] = items.get(row['shipment_id'], [])

                return ({
                    "status": "success",
                    "data": {"list": rows, "total": total, "page": page, "page_size": page_size}
                })
        finally:
            conn.close()

    except Exception as e:
        print(f"[Logistics] 查询运单异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def get_waybill(waybill_id):
    """查询单个运单详情"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT wb.id, wb.waybill_no, wb.provider_id, p.name as provider_name,
                           wb.shipment_id, wb.transport_type, wb.route_name,
                           wb.departure_port, wb.destination_port, wb.destination_warehouse,
                           wb.total_weight_kg, wb.total_volume_cbm, wb.total_cartons,
                           wb.freight_cost_cny, wb.tax_cost_cny, wb.misc_cost_cny,
                           wb.total_cost_cny, wb.cost_per_kg, wb.currency, wb.status,
                           wb.ship_date, wb.eta_date, wb.arrival_date, wb.delivery_date,
                           wb.tracking_url, wb.remark, wb.created_at, wb.updated_at
                    FROM logistics_waybills wb
                    LEFT JOIN logistics_providers p ON wb.provider_id = p.id
                    WHERE wb.id = %s
                """, (waybill_id,))
                row = cursor.fetchone()

                if not row:
                    return ({"status": "error", "message": "运单不存在"}), 404

                for f in ['ship_date', 'eta_date', 'arrival_date', 'delivery_date']:
                    val = row.get(f)
                    if val is not None:
                        row[f] = val.strftime('%Y-%m-%d') if hasattr(val, 'strftime') else str(val)[:10]

                return ({"status": "success", "data": row})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Logistics] 查询运单详情异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def create_waybill(read_json):
    """创建运单"""
    try:
        data = read_json() or {}
        waybill_no = data.get('waybill_no', '').strip() or None
        provider_id = data.get('provider_id')

        if provider_id is None:
            return ({"status": "error", "message": "货代ID不能为空"}), 400

        shipment_id = data.get('shipment_id', '').strip()
        if not shipment_id:
            return ({"status": "error", "message": "货件ID不能为空"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id FROM logistics_providers WHERE id = %s", (provider_id,))
                if not cursor.fetchone():
                    return ({"status": "error", "message": "货代不存在"}), 400

                fields = [
                    'waybill_no', 'provider_id', 'shipment_id', 'transport_type', 'route_name',
                    'departure_port', 'destination_port', 'destination_warehouse',
                    'total_weight_kg', 'total_volume_cbm', 'total_cartons',
                    'freight_cost_cny', 'tax_cost_cny', 'misc_cost_cny',
                    'total_cost_cny', 'cost_per_kg', 'currency', 'status',
                    'ship_date', 'eta_date', 'arrival_date', 'delivery_date',
                    'tracking_url', 'remark'
                ]
                values = [
                    waybill_no,
                    int(provider_id),
                    shipment_id,
                    data.get('transport_type', 1),
                    data.get('route_name', '').strip() or None,
                    data.get('departure_port', '').strip() or None,
                    data.get('destination_port', '').strip() or None,
                    data.get('destination_warehouse', '').strip() or None,
                    _val_or_none(data.get('total_weight_kg'), float),
                    _val_or_none(data.get('total_volume_cbm'), float),
                    _val_or_none(data.get('total_cartons'), int),
                    _val_or_none(data.get('freight_cost_cny'), float),
                    _val_or_none(data.get('tax_cost_cny'), float),
                    _val_or_none(data.get('misc_cost_cny'), float),
                    _val_or_none(data.get('total_cost_cny'), float),
                    _val_or_none(data.get('cost_per_kg'), float),
                    data.get('currency', '').strip() or None,
                    data.get('status', 0),
                    _parse_date(data.get('ship_date')),
                    _parse_date(data.get('eta_date')),
                    _parse_date(data.get('arrival_date')),
                    _parse_date(data.get('delivery_date')),
                    data.get('tracking_url', '').strip() or None,
                    data.get('remark', '').strip() or None,
                ]

                placeholders = ', '.join(['%s'] * len(fields))
                sql = f"INSERT INTO logistics_waybills ({', '.join(fields)}) VALUES ({placeholders})"
                cursor.execute(sql, tuple(values))
                new_id = cursor.lastrowid
                new_status = int(data.get("status") or 0)
                if new_status == WAYBILL_STATUS_COMPLETED:
                    sync_expense(conn, "logistics_waybill", waybill_no, data.get("total_cost_cny"),
                                 new_status == WAYBILL_STATUS_COMPLETED)
                conn.commit()

                return ({"status": "success", "message": "创建成功", "data": {"id": new_id}})
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    except Exception as e:
        print(f"[Logistics] 创建运单异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def update_waybill(read_json, waybill_id):
    """更新运单"""
    try:
        data = read_json() or {}
        waybill_no = data.get('waybill_no', '').strip() or None
        provider_id = data.get('provider_id')

        if provider_id is None:
            return ({"status": "error", "message": "货代ID不能为空"}), 400

        shipment_id = data.get('shipment_id', '').strip()
        if not shipment_id:
            return ({"status": "error", "message": "货件ID不能为空"}), 400

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id FROM logistics_providers WHERE id = %s", (provider_id,))
                if not cursor.fetchone():
                    return ({"status": "error", "message": "货代不存在"}), 400

                # 获取当前运单信息（旧状态、旧单号，用于状态变更判断）
                cursor.execute("SELECT status, waybill_no FROM logistics_waybills WHERE id = %s FOR UPDATE", (waybill_id,))
                old_row = cursor.fetchone()
                if not old_row:
                    return ({"status": "error", "message": "运单不存在"}), 404
                old_waybill_no = old_row['waybill_no']

                fields = [
                    'waybill_no', 'provider_id', 'shipment_id', 'transport_type', 'route_name',
                    'departure_port', 'destination_port', 'destination_warehouse',
                    'total_weight_kg', 'total_volume_cbm', 'total_cartons',
                    'freight_cost_cny', 'tax_cost_cny', 'misc_cost_cny',
                    'total_cost_cny', 'cost_per_kg', 'currency', 'status',
                    'ship_date', 'eta_date', 'arrival_date', 'delivery_date',
                    'tracking_url', 'remark'
                ]
                values = [
                    waybill_no,
                    int(provider_id),
                    shipment_id,
                    data.get('transport_type', 1),
                    data.get('route_name', '').strip() or None,
                    data.get('departure_port', '').strip() or None,
                    data.get('destination_port', '').strip() or None,
                    data.get('destination_warehouse', '').strip() or None,
                    _val_or_none(data.get('total_weight_kg'), float),
                    _val_or_none(data.get('total_volume_cbm'), float),
                    _val_or_none(data.get('total_cartons'), int),
                    _val_or_none(data.get('freight_cost_cny'), float),
                    _val_or_none(data.get('tax_cost_cny'), float),
                    _val_or_none(data.get('misc_cost_cny'), float),
                    _val_or_none(data.get('total_cost_cny'), float),
                    _val_or_none(data.get('cost_per_kg'), float),
                    data.get('currency', '').strip() or None,
                    data.get('status', 0),
                    _parse_date(data.get('ship_date')),
                    _parse_date(data.get('eta_date')),
                    _parse_date(data.get('arrival_date')),
                    _parse_date(data.get('delivery_date')),
                    data.get('tracking_url', '').strip() or None,
                    data.get('remark', '').strip() or None,
                ]

                set_clause = ', '.join([f"{f} = %s" for f in fields])
                sql = f"UPDATE logistics_waybills SET {set_clause} WHERE id = %s"
                cursor.execute(sql, tuple(values + [waybill_id]))
                new_status = int(data.get("status") or 0)
                if new_status == WAYBILL_STATUS_COMPLETED or old_row["status"] != new_status:
                    sync_expense(conn, "logistics_waybill", waybill_no, data.get("total_cost_cny"),
                                 new_status == WAYBILL_STATUS_COMPLETED, previous=old_waybill_no)
                conn.commit()

                return ({"status": "success", "message": "更新成功"})
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    except Exception as e:
        print(f"[Logistics] 更新运单异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def batch_update_waybill_status(read_json):
    """批量修改运单状态"""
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

                sql = f"UPDATE logistics_waybills SET status = %s WHERE id IN ({placeholders})"
                cursor.execute(sql, tuple([new_status] + int_ids))


                # 状态变更时同步支出记录
                cursor.execute(f"""
                    SELECT waybill_no, total_cost_cny FROM logistics_waybills WHERE id IN ({placeholders})
                """, tuple(int_ids))
                for row in cursor.fetchall():
                    sync_expense(conn, 'logistics_waybill', row['waybill_no'], row['total_cost_cny'],
                                 new_status == WAYBILL_STATUS_COMPLETED)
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
        print(f"[Logistics] 批量更新运单状态异常: {e}")
        return ({"status": "error", "message": str(e)}), 500


def delete_waybill(waybill_id):
    """删除运单"""
    try:
        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("DELETE FROM logistics_waybills WHERE id = %s", (waybill_id,))
                conn.commit()

                if cursor.rowcount == 0:
                    return ({"status": "error", "message": "运单不存在"}), 404

                return ({"status": "success", "message": "删除成功"})
        finally:
            conn.close()

    except Exception as e:
        print(f"[Logistics] 删除运单异常: {e}")
        return ({"status": "error", "message": str(e)}), 500
