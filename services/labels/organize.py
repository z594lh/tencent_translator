"""提取箱唛和商品信息、按货代整理压缩包。"""
import os
from services.shops.clients import get_sp_api_client
import io
import re
import requests
import zipfile
import shutil
from datetime import datetime, timedelta
import fitz
from services.inbound.shipping import shipments_for_plan as _get_shipments_by_plan_id, label_boxes as _get_box_ids_by_shipment_id
from core.database import get_db_connection
from services.permissions.shop_scope import current
from services.labels.repository import FBA_LABEL_TASK_DIR, _update_task, _get_task


# ==================== 货代箱唛配置 ====================
# 新增货代时，在此追加配置项即可，无需修改业务逻辑
# 前端统一上传 ZIP 格式，其他格式请前端手动转换
# 每个配置只需定义：
#   fba_pattern        - 从文件名提取 FBA 号的正则
#   agent_code_pattern - 从文件名提取货代运单号的正则（没有则不填）
# 1=>云驼物流（文件名示例：999260527000156-4件-FBA19DYP1G04-SWF2-美东整柜直送统配-华东按KG包税-无单证-92153.pdf）
CARGO_AGENT_CONFIGS = {
    1: {
        'fba_pattern': r'FBA[A-Z0-9]+',
        'agent_code_pattern': r'^(\d+)',
    },
}


def _extract_fba_info_from_text(text):
    """从页面文本中提取 FBA 号和 SKU"""
    # FBA 号：匹配 FBA 开头字符串，保留完整的 FBA 箱号（含末尾 U+数字）
    fba_id = None
    fba_match = re.search(r'FBA[A-Z0-9]+', text, re.IGNORECASE)
    if fba_match:
        fba_id = fba_match.group(0).upper()

    # SKU：匹配 Single SKU 后的值
    sku = None
    sku_match = re.search(r'Single SKU[:\s]+([A-Z0-9][A-Z0-9\-_]*)', text, re.IGNORECASE)
    if sku_match:
        sku = sku_match.group(1)

    return fba_id, sku


def _get_product_names_by_skus(skus, shop_id=None):
    """根据 SKU 列表批量查询中文名"""
    if not skus:
        return {}
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            placeholders = ','.join(['%s'] * len(skus))
            scope = current()
            if shop_id is not None:
                scope.require(shop_id)
            sql = f"""
                SELECT seller_sku,
                       COALESCE(NULLIF(product_name, ''), declare_name_cn) AS name
                FROM product_sales
                WHERE {scope.condition('shop_id')} AND (%s IS NULL OR shop_id=%s)
                  AND BINARY seller_sku IN ({placeholders})
            """
            cursor.execute(sql, (shop_id,shop_id,*skus))
            rows = cursor.fetchall()
            # 无店铺的 PDF 遇到同名 SKU 不猜测归属。
            names = {}
            for row in rows:
                sku = row['seller_sku']
                names[sku] = row['name'] if sku not in names else None
            return {k:v for k,v in names.items() if v}
    finally:
        conn.close()


def _execute_task(task_id, shop_id, inbound_plan_id, crop_config, logistics_provider_id=0):
    """由工作线程执行单个箱唛整理任务（支持多个入库计划ID，逗号分隔）"""
    try:
        _update_task(task_id, status='running', progress=0)

        plan_ids = [p.strip() for p in inbound_plan_id.split(',') if p.strip()]

        # 1. 查询所有入库计划下的所有货件
        all_shipments = []
        for plan_id in plan_ids:
            shipments = _get_shipments_by_plan_id(shop_id, plan_id)
            all_shipments.extend(shipments)

        if not all_shipments:
            _update_task(task_id, status='failed', message='未找到货件记录')
            return

        total = len(all_shipments)
        task_dir = os.path.join(FBA_LABEL_TASK_DIR, task_id)
        os.makedirs(task_dir, exist_ok=True)

        success_count = 0
        fail_messages = []

        for idx, shipment in enumerate(all_shipments):
            shipment_id = shipment['shipment_confirmation_id']
            progress = int((idx / total) * 90)
            _update_task(task_id, progress=progress)

            try:
                # 2. 获取箱子列表
                box_ids = _get_box_ids_by_shipment_id(shop_id, shipment_id)
                if not box_ids:
                    fail_messages.append(f'{shipment_id}: 无箱子记录')
                    continue

                # 3. 调用 SP-API 获取标签下载链接
                client = get_sp_api_client(shop_id=shop_id)
                resp = client.get_shipment_labels(
                    shipment_id=shipment_id,
                    carton_ids=box_ids,
                    page_type='PackageLabel_Thermal_NonPCP',
                    label_type='UNIQUE'
                )
                download_url = resp.get('payload', {}).get('DownloadURL')
                if not download_url:
                    fail_messages.append(f'{shipment_id}: 无下载链接')
                    continue

                # 4. 下载 PDF
                pdf_resp = requests.get(download_url, timeout=60)
                pdf_resp.raise_for_status()
                pdf_bytes = pdf_resp.content

                # 5. 裁剪每页
                doc = fitz.open(stream=pdf_bytes, filetype="pdf")
                x_ratio = crop_config.get('x_ratio', [0, 1])
                y_ratio = crop_config.get('y_ratio', [0, 0.667])
                for page_num in range(len(doc)):
                    page = doc[page_num]
                    rect = page.rect
                    x0 = rect.width * x_ratio[0]
                    x1 = rect.width * x_ratio[1]
                    y0 = rect.height * y_ratio[0]
                    y1 = rect.height * y_ratio[1]
                    page.set_cropbox(fitz.Rect(x0, y0, x1, y1))

                cropped_bytes = io.BytesIO()
                doc.save(cropped_bytes)
                cropped_bytes.seek(0)
                doc.close()

                # 6. 拆分保存（shipment_id 全局唯一，无需额外嵌套）
                cropped_doc = fitz.open(stream=cropped_bytes, filetype="pdf")
                shipment_dir = os.path.join(task_dir, shipment_id)
                os.makedirs(shipment_dir, exist_ok=True)

                def _build_filename(fba_id, sku, page_num=0):
                    name = ''
                    if sku:
                        name_map = _get_product_names_by_skus([sku], shop_id)
                        name = name_map.get(sku) or ''
                    safe_name = re.sub(r'[\\/:*?"<>|]', '', name)
                    safe_sku = re.sub(r'[\\/:*?"<>|]', '', sku or '')
                    if fba_id:
                        return f"{fba_id}_{safe_sku}_{safe_name}.pdf"
                    return f"page_{page_num + 1}_{safe_sku}_{safe_name}.pdf"

                if len(cropped_doc) == 1:
                    # 单页：直接保存，无需拆分
                    page = cropped_doc[0]
                    text = page.get_text()
                    fba_id, sku = _extract_fba_info_from_text(text)
                    filename = _build_filename(fba_id, sku)
                    cropped_doc.save(os.path.join(shipment_dir, filename))
                else:
                    # 多页：逐页拆分
                    skus = set()
                    page_infos = []
                    for page_num in range(len(cropped_doc)):
                        page = cropped_doc[page_num]
                        text = page.get_text()
                        fba_id, sku = _extract_fba_info_from_text(text)
                        page_infos.append((page_num, fba_id, sku))
                        if sku:
                            skus.add(sku)

                    name_map = _get_product_names_by_skus(list(skus), shop_id) if skus else {}

                    for page_num, fba_id, sku in page_infos:
                        name = name_map.get(sku) or ''
                        safe_name = re.sub(r'[\\/:*?"<>|]', '', name)
                        safe_sku = re.sub(r'[\\/:*?"<>|]', '', sku or '')

                        if fba_id:
                            filename = f"{fba_id}_{safe_sku}_{safe_name}.pdf"
                        else:
                            filename = f"page_{page_num + 1}_{safe_sku}_{safe_name}.pdf"

                        new_doc = fitz.open()
                        new_doc.insert_pdf(cropped_doc, from_page=page_num, to_page=page_num)
                        new_doc.save(os.path.join(shipment_dir, filename))
                        new_doc.close()

                cropped_doc.close()
                success_count += 1

            except Exception as e:
                print(f"[Organize Task] 货件 {shipment_id} 处理失败: {e}")
                import traceback
                traceback.print_exc()
                fail_messages.append(f'{shipment_id}: {str(e)}')

        # 7. 处理货代箱唛ZIP（如有）
        task_info = _get_task(task_id)
        cargo_agent_path = task_info.get('cargo_agent_path') if task_info else None
        if cargo_agent_path and os.path.exists(cargo_agent_path):
            try:
                all_shipment_ids = [s['shipment_confirmation_id'] for s in all_shipments]
                _process_cargo_agent_zip(cargo_agent_path, task_dir, all_shipment_ids, logistics_provider_id)
            except Exception as e:
                print(f"[Organize Task] 货代箱唛处理失败: {e}")
                import traceback
                traceback.print_exc()
                fail_messages.append(f'货代箱唛: {str(e)}')

        # 8. 打包 ZIP
        if success_count > 0:
            zip_path = os.path.join(task_dir, 'result.zip')
            with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zf:
                for root, dirs, files in os.walk(task_dir):
                    for file in files:
                        if file == 'result.zip':
                            continue
                        file_path = os.path.join(root, file)
                        arcname = os.path.relpath(file_path, task_dir)
                        zf.write(file_path, arcname)

            message = '; '.join(fail_messages) if fail_messages else ''
            _update_task(task_id, status='completed', progress=100, message=message,
                         result_path=zip_path, completed_at=datetime.now())
        else:
            _update_task(task_id, status='failed', progress=0,
                         message='所有货件处理失败: ' + '; '.join(fail_messages))

    except Exception as e:
        print(f"[Organize Task] 任务 {task_id} 异常: {e}")
        import traceback
        traceback.print_exc()
        _update_task(task_id, status='failed', message=str(e))


def _process_cargo_agent_zip(cargo_agent_path, task_dir, shipment_ids, logistics_provider_id=1):
    """解压货代箱唛ZIP，以货件编号为准匹配并拆分PDF到对应文件夹"""
    config = CARGO_AGENT_CONFIGS.get(logistics_provider_id)
    if not config:
        raise ValueError(f"未找到货代ID {logistics_provider_id} 的配置")

    temp_dir = os.path.join(task_dir, '_cargo_agent_temp')
    os.makedirs(temp_dir, exist_ok=True)

    with zipfile.ZipFile(cargo_agent_path, 'r') as zf:
        zf.extractall(temp_dir)

    # 第一遍：扫描ZIP中所有PDF，按FBA号建立索引
    fba_file_map = {}   # {fba_id: [(filename, root, agent_code), ...]}
    unknown_files = []
    for root, dirs, files in os.walk(temp_dir):
        for filename in files:
            if not filename.lower().endswith('.pdf'):
                continue

            agent_code = ''
            if config.get('agent_code_pattern'):
                agent_code_match = re.match(config['agent_code_pattern'], filename)
                agent_code = agent_code_match.group(1) if agent_code_match else ''

            fba_id = None
            if config.get('fba_pattern'):
                fba_match = re.search(config['fba_pattern'], filename, re.IGNORECASE)
                if fba_match:
                    fba_id = fba_match.group(0).upper()

            if fba_id:
                fba_file_map.setdefault(fba_id, []).append((filename, root, agent_code))
            else:
                unknown_files.append(filename)

    # 第二遍：以当前任务的货件列表为准，逐个匹配
    matched_count = 0
    errors = []
    for shipment_id in shipment_ids:
        matched_files = fba_file_map.get(shipment_id.upper(), [])
        if not matched_files:
            continue

        for filename, root, agent_code in matched_files:
            if agent_code:
                name_prefix = f"货代-{shipment_id.upper()}-{agent_code}"
            else:
                name_prefix = f"货代-{shipment_id.upper()}"

            pdf_path = os.path.join(root, filename)
            try:
                doc = fitz.open(pdf_path)
                dest_dir = os.path.join(task_dir, shipment_id)
                os.makedirs(dest_dir, exist_ok=True)

                if len(doc) == 1:
                    new_filename = f"{name_prefix}.pdf"
                    doc.save(os.path.join(dest_dir, new_filename))
                else:
                    for page_num in range(len(doc)):
                        new_doc = fitz.open()
                        new_doc.insert_pdf(doc, from_page=page_num, to_page=page_num)
                        new_filename = f"{name_prefix}_page_{page_num + 1}.pdf"
                        new_doc.save(os.path.join(dest_dir, new_filename))
                        new_doc.close()

                doc.close()
                matched_count += 1
            except Exception as e:
                print(f"[Cargo Agent] 拆分PDF失败 {filename}: {e}")
                import traceback
                traceback.print_exc()
                errors.append(f'{filename}: {str(e)}')

    shutil.rmtree(temp_dir, ignore_errors=True)

    log_parts = [f"归类完成: {matched_count} 个文件匹配"]
    if unknown_files:
        log_parts.append(f"{len(unknown_files)} 个文件无法提取FBA号")
    if errors:
        log_parts.append(f"{len(errors)} 个文件处理失败")
    print(f"[Cargo Agent] {', '.join(log_parts)}")

    if unknown_files:
        print(f"[Cargo Agent] 无法提取FBA号的文件: {', '.join(unknown_files)}")
