"""选品导入的表头、格式及图片提取。"""
import csv
import io
import os
import openpyxl


BASE_URL = os.getenv('BASE_URL', '').rstrip('/')


IMAGE_DIR = os.path.join('static', 'product_board')


HEADER_MAP = {
    'asin1': 'asin',
    '产品中文名称': 'product_name_cn',
    '图片': 'image_url',
    '销售链接': 'sales_url',
    'AMZ状态': 'amazon_status',
    '评分': 'rating',
    '售价(USD)': 'selling_price_usd',
    '促销价(USD)': 'promo_price_usd',
    '建议售价(29%)': 'suggested_price_usd',
    '采购成本(RMB)': 'purchase_cost_rmb',
    '1天销量': 'sales_1d',
    '3天销量': 'sales_3d',
    '7天销量': 'sales_7d',
    '14天销量': 'sales_14d',
    '30天销量': 'sales_30d',
    '7天毛利(USD)': 'gross_profit_7d_usd',
    '30天毛利(USD)': 'gross_profit_30d_usd',
    '7天毛利率': 'profit_margin_7d',
    '30天毛利率': 'profit_margin_30d',
    '30天退款率': 'refund_rate_30d',
    '60天退款率': 'refund_rate_60d',
    '当月acos': 'acos_current_month',
    '当月tacos': 'tacos_current_month',
    '昨日广告费': 'ad_spend_yesterday',
    '当月广告费': 'ad_spend_current_month',
    '近30天广告费': 'ad_spend_30d',
    '产品开发时间': 'dev_time',
    '第一次到货时间': 'first_arrival_time',
    '最早到货时间': 'earliest_arrival_time',
    'FBA到货时间': 'fba_arrival_time',
    '供应商参考': 'supplier_reference',
    '竞品链接参考': 'competitor_link_reference',
}


ALL_COLUMNS = list(HEADER_MAP.values()) + ['is_listed']


NUMERIC_FIELDS = {
    'rating', 'selling_price_usd', 'promo_price_usd', 'suggested_price_usd',
    'purchase_cost_rmb', 'sales_1d', 'sales_3d', 'sales_7d', 'sales_14d',
    'sales_30d', 'gross_profit_7d_usd', 'gross_profit_30d_usd',
    'profit_margin_7d', 'profit_margin_30d', 'refund_rate_30d',
    'refund_rate_60d', 'acos_current_month', 'tacos_current_month',
    'ad_spend_yesterday', 'ad_spend_current_month', 'ad_spend_30d',
}


PERCENT_FIELDS_RAW = {
    'profit_margin_7d', 'profit_margin_30d', 'refund_rate_30d', 'refund_rate_60d',
}


PERCENT_FIELDS_DECIMAL = {
    'acos_current_month', 'tacos_current_month',
}


def _parse_numeric(value):
    if value is None or value == '':
        return None
    if isinstance(value, (int, float)):
        return value
    s = str(value).replace(',', '').replace('$', '').replace('￥', '').replace('%', '').strip()
    try:
        if '.' in s:
            return float(s)
        return int(s)
    except (ValueError, TypeError):
        return None


def _parse_file_rows(file):
    filename = (file.filename or '').lower()
    print(f"[Product Board] 收到文件: {filename}", flush=True)
    raw = file.read()
    print(f"[Product Board] 文件大小: {len(raw)} bytes", flush=True)

    if filename.endswith(('.xlsx', '.xls')):
        print("[Product Board] 开始 openpyxl read_only 加载...", flush=True)
        wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
        print("[Product Board] openpyxl 加载完成", flush=True)
        ws = wb.active
        rows_iter = ws.iter_rows()
        header_row = next(rows_iter, None)
        if not header_row:
            wb.close()
            return None, None, "Excel 文件为空"
        headers = [str(c.value or '') for c in header_row]
        rows = []
        for r in rows_iter:
            vals = [c.value for c in r]
            rows.append(dict(zip(headers, vals)))
        wb.close()
        print(f"[Product Board] 读取到 {len(rows)} 行数据", flush=True)

        print("[Product Board] 开始 zip 图片提取...", flush=True)
        image_map = _extract_images_from_xlsx(raw, len(rows))
        print(f"[Product Board] 图片提取完成，共 {len(image_map)} 张", flush=True)
        return rows, image_map, None

    # CSV
    content = None
    for enc in ('utf-8-sig', 'utf-8', 'gbk', 'gb2312'):
        try:
            content = raw.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    if content is None:
        return None, None, "文件编码无法识别"
    rows = list(csv.DictReader(io.StringIO(content)))
    print(f"[Product Board] CSV 解析完成，共 {len(rows)} 行", flush=True)
    return rows, {}, None


def _extract_images_from_xlsx(raw, row_count):
    import zipfile
    from xml.etree import ElementTree

    image_map = {}
    try:
        print("[Product Board] 打开 zip...", flush=True)
        zf = zipfile.ZipFile(io.BytesIO(raw))
        names = zf.namelist()
        print(f"[Product Board] zip 内共 {len(names)} 个文件", flush=True)

        drawing_path = 'xl/drawings/drawing1.xml'
        drawing_rels_path = 'xl/drawings/_rels/drawing1.xml.rels'

        if drawing_path not in names:
            print("[Product Board] xlsx 无 drawing 文件，没有嵌入图片", flush=True)
            zf.close()
            return image_map

        rels = {}
        if drawing_rels_path in names:
            print("[Product Board] 解析 drawing rels...", flush=True)
            rel_xml = ElementTree.fromstring(zf.read(drawing_rels_path))
            ns = '{http://schemas.openxmlformats.org/package/2006/relationships}'
            for rel in rel_xml:
                rid = rel.get('Id')
                target = rel.get('Target', '')
                rels[rid] = target.replace('../', 'xl/')
            print(f"[Product Board] 找到 {len(rels)} 个 rel 映射", flush=True)

        print("[Product Board] 解析 drawing XML...", flush=True)
        draw_xml = ElementTree.fromstring(zf.read(drawing_path))
        nsmap = {
            'xdr': 'http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing',
            'a': 'http://schemas.openxmlformats.org/drawingml/2006/main',
            'r': 'http://schemas.openxmlformats.org/officeDocument/2006/relationships',
        }

        anchor_count = 0
        for anchor in draw_xml.iter():
            if 'oneCellAnchor' in anchor.tag or 'twoCellAnchor' in anchor.tag:
                anchor_count += 1
                from_el = anchor.find('xdr:from', nsmap)
                if from_el is None:
                    continue
                row_el = from_el.find('xdr:row', nsmap)
                if row_el is None or row_el.text is None:
                    continue
                anchor_row = int(row_el.text)

                blip = anchor.find('.//a:blip', nsmap)
                if blip is None:
                    continue
                embed = blip.get('{http://schemas.openxmlformats.org/officeDocument/2006/relationships}embed')
                if not embed or embed not in rels:
                    continue

                img_path = rels[embed]
                if img_path in names:
                    data_row_idx = anchor_row - 1  # 去掉表头
                    if 0 <= data_row_idx < row_count:
                        image_map[data_row_idx] = zf.read(img_path)

        zf.close()
        print(f"[Product Board] 遍历 {anchor_count} 个锚点，提取到 {len(image_map)} 张嵌入图片", flush=True)
    except Exception as e:
        print(f"[Product Board] xlsx 图片提取失败: {e}", flush=True)

    return image_map


def _map_row(row):
    mapped = {}
    for key, value in row.items():
        col = HEADER_MAP.get(key, key)
        if col in ALL_COLUMNS:
            if col in NUMERIC_FIELDS:
                mapped[col] = _parse_numeric(value)
            else:
                mapped[col] = str(value).strip() if value else ''
    return mapped


def _save_image_bytes(asin, image_bytes):
    try:
        if image_bytes[:3] == b'\xff\xd8\xff':
            ext = 'jpg'
        elif image_bytes[:4] == b'\x89PNG':
            ext = 'png'
        elif image_bytes[:6] in (b'GIF87a', b'GIF89a'):
            ext = 'gif'
        elif image_bytes[:4] == b'RIFF':
            ext = 'webp'
        else:
            ext = 'jpg'
        filename = f"{asin}.{ext}"
        filepath = os.path.join(IMAGE_DIR, filename)
        with open(filepath, 'wb') as f:
            f.write(image_bytes)
        print(f"[Product Board] 图片已保存: {asin} -> {filepath}")
        return f"{BASE_URL}/static/product_board/{filename}"
    except Exception as e:
        print(f"[Product Board] 图片保存失败 {asin}: {e}")
    return None
