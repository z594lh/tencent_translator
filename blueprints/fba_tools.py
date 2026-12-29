"""
FBA 工具模块 - 亚马逊 SKU 标签生成 / PDF 编辑
"""
from flask import Blueprint, request, jsonify, send_file
import os
from dotenv import load_dotenv

from blueprints.user_auth import login_required, permission_required
from services.labels.barcode import generate_amazon_label_v4
from services.labels.pdf import crop_pdf, split_pdf

import json
import re
import uuid
import shutil

import fitz

# 创建 Blueprint
from services.labels.repository import _create_task, _get_task, _cleanup_old_tasks, _list_tasks, _delete_task_db, _cancel_task_db, _retry_task_db
from services.labels.organize import CARGO_AGENT_CONFIGS, _extract_fba_info_from_text, _get_product_names_by_skus

fba_tools_bp = Blueprint('fba_tools', __name__, url_prefix='/api')

# 加载环境变量
load_dotenv(override=True)
BASE_URL = os.getenv("BASE_URL", "")

CARGO_AGENT_DIR = os.path.join('static', 'cargo_agent')


@fba_tools_bp.route('/fba/label', methods=['POST'])
@login_required
@permission_required('fba_tools:generate')
def create_fba_label():
    """
    生成亚马逊 FBA SKU 标签 PDF
    请求参数: {fnsku, product_name, extra_info, sku, width_mm?, height_mm?}
    """
    try:
        data = request.get_json()
        if not data:
            return jsonify({"status": "error", "message": "请求数据不能为空"}), 400

        fnsku = data.get('fnsku', '').strip()
        product_name = data.get('product_name', '').strip()
        extra_info = data.get('extra_info', '').strip()
        sku = data.get('sku', '').strip()
        width_mm = data.get('width_mm', 50)
        height_mm = data.get('height_mm', 30)

        # 参数校验
        if not fnsku:
            return jsonify({"status": "error", "message": "fnsku 不能为空"}), 400
        if not product_name:
            return jsonify({"status": "error", "message": "product_name 不能为空"}), 400
        if not sku:
            return jsonify({"status": "error", "message": "sku 不能为空"}), 400

        # 打印前端传参，方便调试
        print(f"[FBA Label] 前端参数: fnsku={fnsku!r}, sku={sku!r}, product_name={product_name!r}, extra_info={extra_info!r}, width_mm={width_mm}, height_mm={height_mm}")

        # 数值校验
        try:
            width_mm = float(width_mm)
            height_mm = float(height_mm)
            if width_mm <= 0 or height_mm <= 0:
                return jsonify({"status": "error", "message": "标签尺寸必须大于 0"}), 400
        except (ValueError, TypeError):
            return jsonify({"status": "error", "message": "标签尺寸格式错误"}), 400

        output_dir = os.path.join('static', 'fbatag')
        output_path = generate_amazon_label_v4(
            fnsku=fnsku,
            product_name=product_name,
            extra_info=extra_info,
            sku=sku,
            width_mm=width_mm,
            height_mm=height_mm,
            output_dir=output_dir
        )

        # 构建可访问的 URL
        file_name = os.path.basename(output_path)
        relative_url = f"/static/fbatag/{file_name}"
        file_url = f"{BASE_URL.rstrip('/')}{relative_url}" if BASE_URL else relative_url

        return jsonify({
            "status": "success",
            "message": "标签生成成功",
            "data": {
                "file_name": file_name,
                "file_path": output_path,
                "url": file_url
            }
        })

    except Exception as e:
        print(f"生成 FBA 标签异常: {str(e)}")
        return jsonify({"status": "error", "message": f"生成失败: {str(e)}"}), 500


@fba_tools_bp.route('/pdf/edit', methods=['POST'])
@login_required
@permission_required('fba_tools:generate')
def edit_pdf():
    """
    裁剪 PDF 页面
    请求: multipart/form-data
      - file: 原始 PDF
      - operations: JSON字符串 [{"type":"crop","page":0,"bbox":[left,top,width,height],"scale":1.5}, ...]
    返回: 裁剪后的 PDF 文件流（FBA标签自动提取FBA号+SKU命名，非FBA标签返回原文件名）
    """
    if 'file' not in request.files:
        return jsonify({"status": "error", "message": "请上传 PDF 文件"}), 400

    file = request.files['file']
    original_filename = file.filename or 'cropped.pdf'
    operations_raw = request.form.get('operations', '[]')
    try:
        operations = json.loads(operations_raw)
    except Exception:
        return jsonify({"status": "error", "message": "参数格式错误"}), 400

    try:
        file_bytes = file.read()

        # 尝试提取 FBA 信息，用于自定义文件名
        download_name = original_filename
        try:
            doc_temp = fitz.open(stream=file_bytes, filetype="pdf")
            # 取第一个被裁剪页面的文本
            crop_page = operations[0].get('page', 0) if operations else 0
            if crop_page < len(doc_temp):
                text = doc_temp[crop_page].get_text()
                print(f"[PDF Crop] 第{crop_page}页文本前500字: {text[:500]!r}")
                fba_id, sku = _extract_fba_info_from_text(text)
                print(f"[PDF Crop] 提取结果: fba_id={fba_id!r}, sku={sku!r}")
                if fba_id and sku:
                    name_map = _get_product_names_by_skus([sku])
                    name = name_map.get(sku) or ''
                    safe_name = re.sub(r'[\\/:*?"<>|]', '', name)
                    safe_sku = re.sub(r'[\\/:*?"<>|]', '', sku)
                    download_name = f"{fba_id}_{safe_sku}.pdf"
            doc_temp.close()
        except Exception as e:
            print(f"[PDF Crop] 提取FBA信息失败: {e}")

        output = crop_pdf(file_bytes, operations)
        return send_file(
            output,
            mimetype='application/pdf',
            as_attachment=True,
            download_name=download_name
        )
    except Exception as e:
        return jsonify({"status": "error", "message": f"裁剪失败: {str(e)}"}), 500


@fba_tools_bp.route('/pdf/split', methods=['POST'])
@login_required
@permission_required('fba_tools:generate')
def split_pdf_route():
    """
    拆分 PDF 页面
    请求: multipart/form-data
      - file: 原始 PDF
      - data: JSON字符串 {"pages": [0, 2, ...]}
    返回: 单页时直接返回 PDF；多页时返回 ZIP
    """
    if 'file' not in request.files:
        return jsonify({"status": "error", "message": "请上传 PDF 文件"}), 400

    file = request.files['file']
    data_raw = request.form.get('data', '{}')
    try:
        data = json.loads(data_raw)
    except Exception:
        return jsonify({"status": "error", "message": "参数格式错误"}), 400

    pages = data.get('pages', [])
    if not pages:
        return jsonify({"status": "error", "message": "未指定要拆分的页面"}), 400

    try:
        file_bytes = file.read()

        # 自动提取 FBA 信息并生成自定义文件名
        filenames = {}
        try:
            doc_temp = fitz.open(stream=file_bytes, filetype="pdf")
            page_infos = []
            skus = set()
            for page_num in pages:
                if 0 <= page_num < len(doc_temp):
                    page = doc_temp[page_num]
                    text = page.get_text()
                    fba_id, sku = _extract_fba_info_from_text(text)
                    page_infos.append((page_num, fba_id, sku))
                    if sku:
                        skus.add(sku)
            doc_temp.close()

            if skus:
                name_map = _get_product_names_by_skus(list(skus))
                for page_num, fba_id, sku in page_infos:
                    if fba_id and sku:
                        name = name_map.get(sku) or ''
                        safe_name = re.sub(r'[\\/:*?"<>|]', '', name)
                        safe_sku = re.sub(r'[\\/:*?"<>|]', '', sku)
                        filenames[page_num] = f"{fba_id}_{safe_sku}_{safe_name}.pdf"
        except Exception as e:
            print(f"[PDF Split] 提取FBA信息失败: {e}")
            # 提取失败不影响正常拆分，回退到默认文件名

        output, is_zip, download_name = split_pdf(file_bytes, pages, filenames)
        mimetype = 'application/zip' if is_zip else 'application/pdf'
        return send_file(
            output,
            mimetype=mimetype,
            as_attachment=True,
            download_name=download_name
        )
    except Exception as e:
        return jsonify({"status": "error", "message": f"拆分失败: {str(e)}"}), 500


# ==================== 箱唛自动化整理 ====================


@fba_tools_bp.route('/fba/organize-plan-labels', methods=['POST'])
@login_required
@permission_required('fba_tools:generate')
def organize_plan_labels():
    """
    提交箱唛自动化整理任务
    请求: multipart/form-data
      - shop_id: 店铺ID
      - inbound_plan_id: 入库计划ID，支持逗号分隔多个值，例如 plan1,plan2,plan3
      - merge_tasks: 是否合并为一个任务（默认 "true"）。true 时多个计划合并到一个任务导出一个ZIP；false 时拆分为多个独立任务
      - crop_config: 裁剪配置JSON字符串（可选）
      - cargo_agent_zip: 货代箱唛ZIP文件（可选）
    """
    try:
        shop_id = request.form.get('shop_id', '').strip()
        inbound_plan_id_raw = request.form.get('inbound_plan_id', '').strip()
        merge_tasks = request.form.get('merge_tasks', 'true').strip().lower() in ('true', '1', 'yes')

        if not shop_id:
            return jsonify({"status": "error", "message": "shop_id 不能为空"}), 400
        try:
            shop_id = int(shop_id)
        except ValueError:
            return jsonify({"status": "error", "message": "shop_id 格式错误"}), 400

        if not inbound_plan_id_raw:
            return jsonify({"status": "error", "message": "inbound_plan_id 不能为空"}), 400

        plan_ids = [p.strip() for p in inbound_plan_id_raw.split(',') if p.strip()]
        if not plan_ids:
            return jsonify({"status": "error", "message": "inbound_plan_id 不能为空"}), 400

        print(f"[Organize Labels] shop_id={shop_id}, inbound_plan_id_raw={inbound_plan_id_raw!r}, len={len(inbound_plan_id_raw)}, plan_ids={plan_ids}, merge_tasks={merge_tasks}")

        # 裁剪配置校验
        crop_config_raw = request.form.get('crop_config', '{}')
        try:
            crop_config = json.loads(crop_config_raw) if crop_config_raw else {}
        except Exception:
            crop_config = {}
        if not crop_config:
            crop_config = {"x_ratio": [0, 1], "y_ratio": [0, 0.667]}
        if (not isinstance(crop_config, dict) or
                'x_ratio' not in crop_config or
                'y_ratio' not in crop_config or
                not isinstance(crop_config['x_ratio'], list) or
                not isinstance(crop_config['y_ratio'], list) or
                len(crop_config['x_ratio']) != 2 or
                len(crop_config['y_ratio']) != 2):
            return jsonify({"status": "error", "message": "crop_config 格式错误"}), 400

        # 处理货代箱唛ZIP上传（先保存到一个临时路径，拆分模式时各任务各自复制）
        cargo_agent_path = None
        cargo_agent_file = request.files.get('cargo_agent_zip')
        if cargo_agent_file and cargo_agent_file.filename:
            upload_id = str(uuid.uuid4())
            agent_dir = os.path.join(CARGO_AGENT_DIR, upload_id)
            os.makedirs(agent_dir, exist_ok=True)
            cargo_agent_path = os.path.join(agent_dir, 'cargo_agent.zip')
            cargo_agent_file.save(cargo_agent_path)

        # 货代ID（决定用哪套解析规则）
        if cargo_agent_file and cargo_agent_file.filename:
            logistics_provider_id = request.form.get('logistics_provider_id', '').strip()
            if not logistics_provider_id:
                return jsonify({"status": "error", "message": "上传货代箱唛时必须指定 logistics_provider_id"}), 400
            try:
                logistics_provider_id = int(logistics_provider_id)
            except ValueError:
                return jsonify({"status": "error", "message": "logistics_provider_id 必须是整数"}), 400
            if logistics_provider_id not in CARGO_AGENT_CONFIGS:
                return jsonify({"status": "error", "message": f"不支持的货代ID: {logistics_provider_id}"}), 400
        else:
            logistics_provider_id = 0

        # 清理过期任务
        _cleanup_old_tasks()

        if merge_tasks:
            # 合并模式：一个任务，入库计划ID逗号分隔存入
            task_id = str(uuid.uuid4())
            _create_task(task_id, shop_id, inbound_plan_id_raw, crop_config, cargo_agent_path, logistics_provider_id)
            return jsonify({
                "status": "success",
                "message": "任务已提交",
                "data": {"task_id": task_id}
            })
        else:
            # 拆分模式：每个入库计划ID独立一个任务，货代ZIP各自复制一份
            task_ids = []
            for plan_id in plan_ids:
                task_id = str(uuid.uuid4())
                task_cargo_path = None
                if cargo_agent_path:
                    task_agent_dir = os.path.join(CARGO_AGENT_DIR, task_id)
                    os.makedirs(task_agent_dir, exist_ok=True)
                    task_cargo_path = os.path.join(task_agent_dir, 'cargo_agent.zip')
                    shutil.copy2(cargo_agent_path, task_cargo_path)
                _create_task(task_id, shop_id, plan_id, crop_config, task_cargo_path, logistics_provider_id)
                task_ids.append(task_id)

            # 清理临时上传文件
            if cargo_agent_path:
                shared_dir = os.path.dirname(cargo_agent_path)
                if os.path.exists(shared_dir):
                    shutil.rmtree(shared_dir, ignore_errors=True)

            return jsonify({
                "status": "success",
                "message": f"已提交 {len(task_ids)} 个任务",
                "data": {"task_ids": task_ids}
            })

    except Exception as e:
        print(f"[Organize Labels] 提交任务异常: {e}")
        import traceback
        traceback.print_exc()
        return jsonify({"status": "error", "message": str(e)}), 500


@fba_tools_bp.route('/fba/organize-plan-labels/tasks/<task_id>', methods=['GET'])
@login_required
@permission_required('fba_tools:generate')
def get_organize_task(task_id):
    """查询箱唛整理任务进度"""
    try:
        task = _get_task(task_id)
        if not task:
            return jsonify({"status": "error", "message": "任务不存在"}), 404

        result = {
            "task_id": task['id'],
            "status": task['status'],
            "progress": task['progress'],
            "message": task['message'] or '',
            "created_at": task['created_at'].isoformat() if task['created_at'] else None,
            "completed_at": task['completed_at'].isoformat() if task['completed_at'] else None,
        }

        if task['status'] == 'completed' and task['result_path']:
            result['download_url'] = f"/api/fba/organize-plan-labels/tasks/{task_id}/download"
        else:
            result['download_url'] = None

        return jsonify({"status": "success", "data": result})

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@fba_tools_bp.route('/fba/organize-plan-labels/tasks/<task_id>/download', methods=['GET'])
@login_required
@permission_required('fba_tools:generate')
def download_organize_task(task_id):
    """下载箱唛整理结果 ZIP"""
    try:
        task = _get_task(task_id)
        if not task:
            return jsonify({"status": "error", "message": "任务不存在"}), 404

        if task['status'] != 'completed':
            return jsonify({"status": "error", "message": "任务尚未完成"}), 400

        result_path = task['result_path']
        if not result_path or not os.path.exists(result_path):
            return jsonify({"status": "error", "message": "结果文件不存在"}), 404

        return send_file(
            result_path,
            mimetype='application/zip',
            as_attachment=True,
            download_name=f"labels_{task_id[:8]}.zip"
        )

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


# ==================== 后台工作线程 + CURD ====================


@fba_tools_bp.route('/fba/organize-plan-labels/tasks', methods=['GET'])
@login_required
@permission_required('fba_tools:generate')
def list_organize_tasks():
    """查询箱唛整理任务列表"""
    try:
        shop_id = request.args.get('shop_id', '').strip()
        if not shop_id:
            return jsonify({"status": "error", "message": "shop_id 不能为空"}), 400
        try:
            shop_id = int(shop_id)
        except ValueError:
            return jsonify({"status": "error", "message": "shop_id 格式错误"}), 400

        status = request.args.get('status', '').strip() or None
        page = request.args.get('page', 1)
        page_size = request.args.get('page_size', 10)
        try:
            page = max(1, int(page))
            page_size = max(1, min(100, int(page_size)))
        except ValueError:
            page = 1
            page_size = 10

        result = _list_tasks(shop_id, status=status, page=page, page_size=page_size)

        for item in result['list']:
            item['created_at'] = item['created_at'].isoformat() if item['created_at'] else None
            item['completed_at'] = item['completed_at'].isoformat() if item['completed_at'] else None
            item['expired_at'] = item['expired_at'].isoformat() if item['expired_at'] else None
            if item['status'] == 'completed' and item['result_path']:
                item['download_url'] = f"/api/fba/organize-plan-labels/tasks/{item['id']}/download"
            else:
                item['download_url'] = None

        return jsonify({"status": "success", "data": result})

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@fba_tools_bp.route('/fba/organize-plan-labels/tasks/<task_id>', methods=['DELETE'])
@login_required
@permission_required('fba_tools:generate')
def delete_organize_task(task_id):
    """删除箱唛整理任务"""
    try:
        success = _delete_task_db(task_id)
        if not success:
            return jsonify({"status": "error", "message": "任务不存在"}), 404
        return jsonify({"status": "success", "message": "任务已删除"})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@fba_tools_bp.route('/fba/organize-plan-labels/tasks/<task_id>/cancel', methods=['POST'])
@login_required
@permission_required('fba_tools:generate')
def cancel_organize_task(task_id):
    """取消箱唛整理任务"""
    try:
        success, message = _cancel_task_db(task_id)
        if not success:
            return jsonify({"status": "error", "message": message}), 400
        return jsonify({"status": "success", "message": "任务已取消"})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@fba_tools_bp.route('/fba/organize-plan-labels/tasks/<task_id>/retry', methods=['POST'])
@login_required
@permission_required('fba_tools:generate')
def retry_organize_task(task_id):
    """重试箱唛整理任务"""
    try:
        new_task_id, message = _retry_task_db(task_id)
        if not new_task_id:
            return jsonify({"status": "error", "message": message}), 400
        return jsonify({"status": "success", "message": "任务已重新提交", "data": {"task_id": new_task_id}})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500
