"""按货代模板导入运单。"""
import io
from datetime import datetime, date
import openpyxl
from core.database import get_db_connection


_PROVIDER_COLUMN_MAPPINGS = {
    1: {
        'header_row': 6,
        'columns': {
            'waybill_no': 3,
            'shipment_id': 12,
            'route_name': 4,
            'total_cartons': 6,
            'total_weight_kg': 7,
            'cost_per_kg': 8,
            'freight_cost_cny': 9,
            'misc_cost_cny': 10,
            'total_cost_cny': 11,
            'destination_warehouse': 13,
            'ship_date': 2,
        },
    },
}


def _find_header_row(ws):
    """在 Excel 前 20 行中找非空单元格最多的行作为表头行"""
    best_row = 1
    best_cnt = 0
    for row_idx in range(1, min(ws.max_row + 1, 20)):
        row_values = [ws.cell(row=row_idx, column=col).value for col in range(1, ws.max_column + 1)]
        cnt = sum(1 for v in row_values if v is not None and str(v).strip())
        if cnt > best_cnt:
            best_cnt = cnt
            best_row = row_idx
    return best_row


def _parse_date(val):
    """将各种日期值转为 'YYYY-MM-DD' 字符串，失败返回 None"""
    if val is None:
        return None
    if isinstance(val, (datetime, date)):
        return val.strftime('%Y-%m-%d')
    s = str(val).strip()
    if not s:
        return None

    date_formats = [
        '%a, %d %b %Y %H:%M:%S %Z',  # 'Mon, 18 May 2026 00:00:00 GMT'
        '%Y-%m-%dT%H:%M:%S',          # '2026-05-18T00:00:00'
        '%Y-%m-%d %H:%M:%S',          # '2026-05-18 00:00:00'
        '%Y/%m/%d',                    # '2026/05/18'
        '%Y-%m-%d',                    # '2026-05-18'
    ]
    from datetime import datetime as dt
    for fmt in date_formats:
        try:
            return dt.strptime(s.split('.')[0], fmt).strftime('%Y-%m-%d')
        except (ValueError, TypeError):
            continue

    return s[:10]


def _parse_num(val, cast=float):
    """安全地将值转为数字，失败返回 None"""
    if val is None or val == '':
        return None
    try:
        return cast(val)
    except (ValueError, TypeError):
        return None


def import_waybills(form_data, uploads):
    """导入货代账单 Excel"""
    try:
        provider_id = form_data.get('provider_id', '').strip()
        if not provider_id:
            return ({"status": "error", "message": "货代ID不能为空"}), 400

        provider_id = int(provider_id)
        file = uploads.get('file')
        if not file:
            return ({"status": "error", "message": "请上传 Excel 文件"}), 400

        filename = file.filename.lower()
        if not filename.endswith(('.xlsx', '.xls')):
            return ({"status": "error", "message": "仅支持 .xlsx / .xls 格式"}), 400

        wb = openpyxl.load_workbook(io.BytesIO(file.read()), data_only=True)
        ws = wb.active

        header_row_str = form_data.get('header_row', '').strip()
        if provider_id not in _PROVIDER_COLUMN_MAPPINGS:
            return ({"status": "error", "message": f"货代 {provider_id} 未配置列映射，请联系管理员"}), 400
        provider_cfg = _PROVIDER_COLUMN_MAPPINGS[provider_id]
        index_map = provider_cfg['columns']

        if header_row_str:
            header_row = int(header_row_str)
        else:
            header_row = provider_cfg.get('header_row', 0) or _find_header_row(ws)
        headers = [ws.cell(row=header_row, column=col).value for col in range(1, ws.max_column + 1)]

        conn = get_db_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id FROM logistics_providers WHERE id = %s", (provider_id,))
                if not cursor.fetchone():
                    return ({"status": "error", "message": "货代不存在"}), 400

                import_count = 0
                skip_count = 0
                row_count = 0
                for row_idx in range(header_row + 1, ws.max_row + 1):
                    row_count += 1
                    def get_cell(key):
                        col = index_map.get(key)
                        if col:
                            return ws.cell(row=row_idx, column=col).value
                        return None

                    waybill_no = str(get_cell('waybill_no') or '').strip() or None
                    shipment_id = str(get_cell('shipment_id') or '').strip() or None
                    if not waybill_no and not shipment_id:
                        skip_count += 1
                        continue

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
                        provider_id,
                        shipment_id,
                        _parse_num(get_cell('transport_type'), int) or 1,
                        str(get_cell('route_name') or '').strip() or None,
                        str(get_cell('departure_port') or '').strip() or None,
                        str(get_cell('destination_port') or '').strip() or None,
                        str(get_cell('destination_warehouse') or '').strip() or None,
                        _parse_num(get_cell('total_weight_kg')),
                        _parse_num(get_cell('total_volume_cbm')),
                        _parse_num(get_cell('total_cartons'), int),
                        _parse_num(get_cell('freight_cost_cny')),
                        _parse_num(get_cell('tax_cost_cny')),
                        _parse_num(get_cell('misc_cost_cny')),
                        _parse_num(get_cell('total_cost_cny')),
                        _parse_num(get_cell('cost_per_kg')),
                        str(get_cell('currency') or '').strip() or None,
                        _parse_num(get_cell('status'), int) or 0,
                        _parse_date(get_cell('ship_date')),
                        _parse_date(get_cell('eta_date')),
                        _parse_date(get_cell('arrival_date')),
                        _parse_date(get_cell('delivery_date')),
                        str(get_cell('tracking_url') or '').strip() or None,
                        str(get_cell('remark') or '').strip() or None,
                    ]

                    placeholders = ', '.join(['%s'] * len(fields))
                    sql = f"INSERT INTO logistics_waybills ({', '.join(fields)}) VALUES ({placeholders})"
                    cursor.execute(sql, tuple(values))
                    import_count += 1

                conn.commit()
                return ({
                    "status": "success",
                    "message": f"导入成功，共 {import_count} 条运单",
                    "data": {
                        "count": import_count,
                        "header_row": header_row,
                        "total_data_rows": row_count,
                        "skipped_rows": skip_count,
                        "mapped_columns": dict(index_map),
                        "raw_headers": [str(h).strip() if h else '' for h in headers]
                    }
                })
        finally:
            conn.close()

    except Exception as e:
        print(f"[Logistics] 导入运单异常: {e}")
        return ({"status": "error", "message": str(e)}), 500
