"""发票数据与 Excel 模板导出。"""
import io
import json
import os
import urllib.request
from decimal import Decimal
from urllib.parse import urlparse
from services.inbound.shipping import VALID, shipments_for_plan as _get_shipments_by_inbound_plan
from core.database import get_db_connection
from services.shops.customs import for_shipment
from openpyxl import load_workbook
from openpyxl.styles import Alignment, Font, Border, Side
from openpyxl.drawing.image import Image as XLImage
from openpyxl.drawing.spreadsheet_drawing import OneCellAnchor, AnchorMarker
from openpyxl.drawing.xdr import XDRPositiveSize2D
from openpyxl.utils.units import pixels_to_EMU
from PIL import Image as PILImage


TEMPLATES_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    'static', 'shipping_invoice_templates'
)


def _convert_length(value, unit):
    """
    将箱规长度统一转换为厘米

    简介: 支持英寸 (IN) 和厘米 (CM) 两种单位。

    详细:
      - IN: value * 2.54 → cm
      - CM: 原值返回
      - 其他单位或空值: 原值返回
    """
    if value is None or unit is None:
        return None
    unit = unit.upper()
    if unit == "IN":
        return float(value) * 2.54
    if unit == "CM":
        return float(value)
    return float(value)


def _convert_weight(value, unit):
    """
    将箱规重量统一转换为千克

    简介: 支持磅 (LB) 和千克 (KG) 两种单位及其常见别名。

    详细:
      - LB / LBS / POUND / POUNDS: value * 0.453592 → kg
      - KG / KGS / KILOGRAM / KILOGRAMS: 原值返回
      - 其他单位或空值: 原值返回
    """
    if value is None or unit is None:
        return None
    unit = unit.upper()
    if unit in ("LB", "LBS", "POUND", "POUNDS"):
        return float(value) * 0.453592
    if unit in ("KG", "KGS", "KILOGRAM", "KILOGRAMS"):
        return float(value)
    return float(value)


class DeclarationError(ValueError):
    """仅包含可向本店操作员展示的缺失信息。"""


def _fetch_shipment_invoice_data(shop_id, shipment_id, customs_choice=None, *, batch_versions=None):
    """
    查询货件发票导出数据

    简介: 根据店铺和货件 ID 查询箱规、关联产品信息，组装为模板填充用的数据结构。

    详细:
      1. 按店铺和 FBA 确认号获取仓库和参考号
      2. 按内部货件 ID 查询箱规及实装商品行
      3. 收集所有 msku，批量查询 products 表获取产品详情
      4. 逐箱逐 item 计算总数量和总货值，整合返回

    返回:
        (warehouse_id, [dict, ...])
        warehouse_id: 目标仓库编号
        list: 每箱每 SKU 一行的填充数据
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                f"""SELECT s.shipment_id,s.destination_warehouse_id,s.amazon_reference_id,s.destination_address_json
                    FROM amazon_inbound_shipments s JOIN amazon_inbound_plans p USING(shop_id,inbound_plan_id)
                    WHERE s.shop_id=%s AND s.shipment_confirmation_id=%s AND {VALID}""",
                (shop_id, shipment_id),
            )
            shipment_row = cursor.fetchone()
            warehouse_id = shipment_row["destination_warehouse_id"] if shipment_row else ""
            amazon_reference_id = shipment_row["amazon_reference_id"] if shipment_row else ""

            if not shipment_row:
                return warehouse_id, []
            address = json.loads(shipment_row["destination_address_json"] or "{}") or {}
            try:
                customs = for_shipment(cursor,shop_id,address.get('countryCode'),customs_choice,batch_versions)
            except ValueError as exc:
                raise DeclarationError(str(exc)) from None
            cursor.execute(
                """SELECT b.*,i.sku msku,i.quantity units,i.asin,i.fnsku
                   FROM amazon_inbound_boxes b LEFT JOIN amazon_inbound_box_items i ON i.box_row_id=b.id
                   WHERE b.shop_id=%s AND b.shipment_id=%s ORDER BY b.box_id,b.id,i.id""",
                (shop_id, shipment_row["shipment_id"]),
            )
            boxes = cursor.fetchall()
            if any(not box["msku"] or (box["quantity"] or 0)<=0 or (box["units"] or 0)<=0 for box in boxes):
                raise DeclarationError("部分箱子缺少 SKU 或有效数量，请先核对装箱明细")
            msku_set = {box["msku"] for box in boxes}

            product_map = {}
            if msku_set:
                placeholders = ",".join(["%s"] * len(msku_set))
                cursor.execute(
                    f"""SELECT seller_sku, draft, declare_name_en, declare_name_cn,
                               material_en, material_cn, purpose, brand, model,
                               declare_value, currency, hs_code, is_electric, is_magnetic,
                               amazon_internal_id, sales_url,
                               weight_kg, dimensions_cm, asin, image_url, fnsku
                        FROM product_sales WHERE shop_id=%s AND BINARY seller_sku IN ({placeholders})""",
                    (shop_id,*msku_set),
                )
                for prod in cursor.fetchall():
                    product_map[prod["seller_sku"]] = prod

            results = []
            for box in boxes:
                msku = box["msku"]
                prod = product_map.get(msku, {})
                box_qty = box["quantity"]
                item_qty = box["units"]
                total_qty = box_qty * item_qty
                if (not prod or prod['draft'] or not prod['declare_name_cn'] or not prod['declare_name_en']
                        or not prod['currency'] or (prod['declare_value'] or 0) <= 0
                        or (box['asin'] and prod['asin'] and box['asin'] != prod['asin'])):
                    raise DeclarationError(f"请先核对本店产品 {msku} 的关联、申报名及申报货值")
                unit_price = prod['declare_value']
                total_value = float(unit_price * total_qty)

                results.append({
                    "image_url": prod.get("image_url") or "",
                    "is_declare": "否",
                    "carton_count": box_qty,
                    "declare_name_en": prod.get("declare_name_en") or "",
                    "declare_name_cn": prod.get("declare_name_cn") or "",
                    "material_en": prod.get("material_en") or "",
                    "material_cn": prod.get("material_cn") or "",
                    "purpose": prod.get("purpose") or "",
                    "brand": prod.get("brand") or "",
                    "model": prod.get("model") or "",
                    "unit_quantity": item_qty,
                    "total_quantity": total_qty,
                    "unit_declare_value": float(unit_price),
                    "total_declare_value": total_value,
                    "currency": prod["currency"],
                    "carton_weight_kg": (
                        round(_convert_weight(box.get("weight_value"), box.get("weight_unit")), 3)
                        if _convert_weight(box.get("weight_value"), box.get("weight_unit"))
                        else ""
                    ),
                    "hs_code": prod.get("hs_code") or "",
                    "is_electric": "是" if prod.get("is_electric") else "否",
                    "is_magnetic": "是" if prod.get("is_magnetic") else "否",
                    "fba_box_id": box.get("box_id") or "",
                    "amazon_reference_id": amazon_reference_id or "",
                    "carton_length_cm": (
                        round(_convert_length(box.get("dimensions_length"), box.get("dimensions_unit")), 2)
                        if _convert_length(box.get("dimensions_length"), box.get("dimensions_unit"))
                        else ""
                    ),
                    "carton_width_cm": (
                        round(_convert_length(box.get("dimensions_width"), box.get("dimensions_unit")), 2)
                        if _convert_length(box.get("dimensions_width"), box.get("dimensions_unit"))
                        else ""
                    ),
                    "carton_height_cm": (
                        round(_convert_length(box.get("dimensions_height"), box.get("dimensions_unit")), 2)
                        if _convert_length(box.get("dimensions_height"), box.get("dimensions_unit"))
                        else ""
                    ),
                    "warehouse_code": warehouse_id,
                    "delivery_address": address.get("stateOrProvinceCode") or "",
                    "country": address.get("countryCode") or "",
                    "vat_number": customs.get("vat_number") or "",
                    "eori_number": customs.get("eori_number") or "",
                    "sales_url": prod.get("sales_url") or "",
                    "product_weight_kg": float(prod.get("weight_kg")) if prod.get("weight_kg") else "",
                    "product_dimensions": prod.get("dimensions_cm") or "",
                    "asin": box.get("asin") or prod.get("asin") or "",
                    "fnsku": box.get("fnsku") or prod.get("fnsku") or "",
                })

            return warehouse_id, results
    finally:
        conn.close()


def _get_invoice_config(provider_id):
    """
    获取货代发票模板配置

    简介: 从 logistics_invoice_configs 表查询货代对应的模板文件、表头行、数据起始行和字段映射。

    详细:
      - field_mappings 在库中为 JSON 字符串，读取时自动解析为 list
      - 拼接完整的 template_path（TEMPLATES_DIR + template_file）

    返回:
        dict 或 None（未找到配置时）:
            { provider_id, template_file, template_path, header_row, data_start_row, field_mappings }
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """SELECT provider_id, template_file, header_row, data_start_row, field_mappings
                   FROM logistics_invoice_configs WHERE provider_id = %s""",
                (provider_id,)
            )
            row = cursor.fetchone()
            if not row:
                return None
            row['field_mappings'] = json.loads(row['field_mappings']) if isinstance(row['field_mappings'], str) else row['field_mappings']
            row['template_path'] = os.path.join(TEMPLATES_DIR, row['template_file'])
            return row
    finally:
        conn.close()


def _build_excel(data, provider_id):
    """
    基于货代配置和模板构建发票 xlsx

    简介: 加载货代上传的 Excel 模板，按字段映射填充数据行，并插入产品图片。

    详细:
      1. 读取 logistics_invoice_configs 中的模板路径和字段映射
      2. 解析模板表头，建立 header_name ↔ field_key 映射
      3. 逐行填充数据，应用边框和对齐样式
      4. 如果模板包含 image_url 列，下载/加载图片并插入对应单元格
         - 支持本地路径（/static/ 开头）和远程 URL
         - 图片自动缩放至 60x50px 缩略图，居中放置
      5. 返回 BytesIO 流

    返回:
        io.BytesIO: Excel 文件内存流
    """
    config = _get_invoice_config(provider_id)
    if not config:
        raise ValueError(f"未找到货代 {provider_id} 的发票配置")

    template_path = config['template_path']
    header_row = config['header_row']
    data_start_row = config['data_start_row']
    field_mappings = config['field_mappings']

    field_to_header = {m['field_key']: m['header_name'] for m in field_mappings}
    header_to_field = {m['header_name']: m['field_key'] for m in field_mappings}

    wb = load_workbook(template_path)
    ws = wb.active

    headers = []
    for col in range(1, ws.max_column + 1):
        cell_value = ws.cell(row=header_row, column=col).value
        if cell_value:
            headers.append(str(cell_value))
        else:
            break

    img_col_idx = None
    for idx, h in enumerate(headers, 1):
        fk = header_to_field.get(h, '')
        if fk == 'image_url':
            img_col_idx = idx
            break

    if not headers:
        headers = sorted(field_mappings, key=lambda m: m.get('sort_order', 0))
        headers = [m['header_name'] for m in headers]

    thin_border = Border(
        left=Side(style="thin"),
        right=Side(style="thin"),
        top=Side(style="thin"),
        bottom=Side(style="thin"),
    )

    for row_offset, row_data in enumerate(data):
        row_idx = data_start_row + row_offset
        ws.row_dimensions[row_idx].height = 60
        for col_idx, header_name in enumerate(headers, 1):
            field_key = header_to_field.get(header_name)
            if field_key:
                cell = ws.cell(row=row_idx, column=col_idx, value=row_data.get(field_key))
                cell.border = thin_border
                cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)

    if img_col_idx:
        for row_offset, row_data in enumerate(data):
            row_idx = data_start_row + row_offset
            img_url = row_data.get("image_url")
            if not img_url:
                continue
            try:
                pil_img = None
                parsed = urlparse(img_url)
                path = parsed.path
                if path.startswith("/static/") or path.startswith("static/"):
                    local_path = path.lstrip("/")
                    pil_img = PILImage.open(local_path)
                else:
                    req = urllib.request.Request(
                        img_url, headers={"User-Agent": "Mozilla/5.0"}
                    )
                    with urllib.request.urlopen(req, timeout=15) as response:
                        image_bytes = response.read()
                    pil_img = PILImage.open(io.BytesIO(image_bytes))

                if pil_img.mode in ("RGBA", "LA", "P"):
                    background = PILImage.new("RGB", pil_img.size, (255, 255, 255))
                    if pil_img.mode == "P":
                        pil_img = pil_img.convert("RGBA")
                    if pil_img.mode in ("RGBA", "LA"):
                        background.paste(pil_img, mask=pil_img.split()[-1])
                        pil_img = background
                    else:
                        pil_img = pil_img.convert("RGB")

                max_width = 60
                max_height = 50
                pil_img.thumbnail((max_width, max_height), PILImage.LANCZOS)

                img_buf = io.BytesIO()
                pil_img.save(img_buf, format="PNG")
                img_buf.seek(0)
                xl_img = XLImage(img_buf)

                cell_width_px = 84
                cell_height_px = 80
                offset_x = max(0, (cell_width_px - xl_img.width) // 2)
                offset_y = max(0, (cell_height_px - xl_img.height) // 2)

                marker = AnchorMarker(
                    col=img_col_idx - 1,
                    row=row_idx - 1,
                    colOff=pixels_to_EMU(offset_x),
                    rowOff=pixels_to_EMU(offset_y),
                )
                size = XDRPositiveSize2D(
                    cx=pixels_to_EMU(xl_img.width),
                    cy=pixels_to_EMU(xl_img.height),
                )
                xl_img.anchor = OneCellAnchor(_from=marker, ext=size)
                ws._images.append(xl_img)

                cell = ws.cell(row=row_idx, column=img_col_idx)
                cell.value = None
            except Exception as e:
                print(f"[Invoice Export] 图片插入失败 [{img_url}]: {e}")
                pass

    output = io.BytesIO()
    wb.save(output)
    output.seek(0)
    return output
