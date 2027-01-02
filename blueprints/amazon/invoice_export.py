"""
Amazon 货件发票导出模块

简介: 根据 Amazon 货件信息生成发票模板 xlsx，支持单货件导出与批量整理任务。

前端接口:
  - GET  /api/amazon/shipments/<id>/invoice/export        导出单个货件发票
  - POST /api/amazon/invoices/organize                    提交批量整理任务
  - GET  /api/amazon/invoices/organize/tasks              查询任务列表
  - GET  /api/amazon/invoices/organize/tasks/<id>         查询任务进度
  - GET  /api/amazon/invoices/organize/tasks/<id>/download 下载结果 zip
  - DELETE /api/amazon/invoices/organize/tasks/<id>       删除任务
  - POST /api/amazon/invoices/organize/tasks/<id>/cancel  取消任务
  - POST /api/amazon/invoices/organize/tasks/<id>/retry   重试任务

详细:
  1. 单货件导出：根据 shipment_id + shop_id + provider_id 查询货件箱规、产品信息、
     匹配对应货代的发票模板，填充数据后返回 xlsx。
  2. 批量整理：根据 inbound_plan_id 提交异步任务，后台 Worker 遍历该计划下所有货件，
     逐个生成 xlsx 并打包为 zip；前端轮询任务进度后下载。
  3. 后台 Worker 由独立 worker.py 进程拉起，每 3 秒轮询 pending 任务。
"""
import os
import uuid

from flask import Blueprint, request, jsonify, send_file
from blueprints.user_auth import login_required, permission_required

from services.invoices.export import _fetch_shipment_invoice_data, _build_excel
from services.invoices.repository import _create_invoice_task, _get_invoice_task, _list_invoice_tasks, _delete_invoice_task_db, _cancel_invoice_task_db, _retry_invoice_task_db, _cleanup_old_invoice_tasks

amazon_invoice_export_bp = Blueprint('amazon_invoice_export', __name__, url_prefix='/api')

# ============================================================
# 前端接口
# ============================================================

@amazon_invoice_export_bp.route('/amazon/shipments/<shipment_id>/invoice/export', methods=['GET'])
@login_required
@permission_required('amazon_invoice_export:export')
def export_shipment_invoice(shipment_id):
    """
    导出单个货件发票 xlsx

    简介: 根据货件编号生成对应货代的发票模板并返回 Excel 文件。

    详细:
      - 查询货件箱规及关联产品信息
      - 匹配货代发票模板配置
      - 填充数据并插入产品图片（本地路径或远程 URL）
      - 返回 .xlsx 文件流供前端下载

    查询参数:
        shop_id     (必填) 店铺ID
        provider_id (必填) 货代ID，决定使用哪套发票模板
    """
    try:
        shop_id = _require_shop_id()
        provider_id = request.args.get('provider_id', '').strip()
        if not provider_id:
            return jsonify({"status": "error", "message": "缺少必要参数: provider_id"}), 400
        try:
            provider_id = int(provider_id)
        except ValueError:
            return jsonify({"status": "error", "message": "provider_id 必须是整数"}), 400
        _, data = _fetch_shipment_invoice_data(shop_id=shop_id, shipment_id=shipment_id, customs_choice=request.args.get("customs_choice"))
        if not data:
            return jsonify({"status": "error", "message": "该货件没有箱子数据"}), 404

        xlsx_io = _build_excel(data, provider_id=provider_id)
        filename = f"{shipment_id}.xlsx"

        return send_file(
            xlsx_io,
            mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            as_attachment=True,
            download_name=filename,
        )

    except ValueError as e:
        return jsonify({"status": "error", "message": str(e)}), 400
    except Exception as e:
        print(f"[Invoice Export] 导出异常: {str(e)}")
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_invoice_export_bp.route('/amazon/invoices/organize', methods=['POST'])
@login_required
@permission_required('amazon_invoice_export:export')
def submit_invoice_organize_task():
    """
    提交货件发票批量整理任务

    简介: 根据入库计划 ID 提交异步任务，后台自动生成该计划下所有货件的发票并打包为 zip。

    详细:
      - 先清理过期任务，避免堆积
      - 创建任务记录（状态 pending）
      - 后台 Worker 自动拾取并执行

    请求体 (JSON):
        shop_id         (必填) 店铺ID
        inbound_plan_id (必填) 入库计划ID
        provider_id     (必填) 货代ID

    返回:
        { status, message, data: { task_id } }
    """
    try:
        data = request.get_json() or {}
        shop_id = data.get('shop_id')
        inbound_plan_id = (data.get('inbound_plan_id') or '').strip()
        provider_id = data.get('provider_id')

        if not shop_id:
            return jsonify({"status": "error", "message": "shop_id 不能为空"}), 400
        try:
            shop_id = int(shop_id)
        except ValueError:
            return jsonify({"status": "error", "message": "shop_id 格式错误"}), 400

        if not inbound_plan_id:
            return jsonify({"status": "error", "message": "inbound_plan_id 不能为空"}), 400

        if not provider_id:
            return jsonify({"status": "error", "message": "provider_id 不能为空"}), 400
        try:
            provider_id = int(provider_id)
        except ValueError:
            return jsonify({"status": "error", "message": "provider_id 必须是整数"}), 400

        _cleanup_old_invoice_tasks()
        task_id = str(uuid.uuid4())
        _create_invoice_task(task_id, shop_id, inbound_plan_id, provider_id, data.get("customs_choice"))

        return jsonify({
            "status": "success",
            "message": "任务已提交",
            "data": {"task_id": task_id}
        })

    except ValueError as exc:
        return jsonify(status="error",message=str(exc)),400
    except Exception as e:
        print(f"[Invoice Organize] 提交任务异常: {type(e).__name__}")
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_invoice_export_bp.route('/amazon/invoices/organize/tasks', methods=['GET'])
@login_required
@permission_required('amazon_invoice_export:export')
def list_invoice_organize_tasks():
    """
    查询发票整理任务列表

    简介: 分页查询指定店铺下的任务，可按状态过滤，已完成任务附带下载链接。

    查询参数:
        shop_id   (必填) 店铺ID
        status    (可选) 按状态过滤: pending / running / completed / failed / cancelled
        page      (可选) 页码，默认 1
        page_size (可选) 每页条数，默认 10，最大 100

    返回:
        { status, data: { list, total, page, page_size } }
    """
    try:
        shop_id = request.args.get('shop_id', '').strip()
        if not shop_id:
            return jsonify({"status": "error", "message": "shop_id 不能为空"}), 400
        try:
            shop_id = int(shop_id)
        except ValueError:
            return jsonify({"status": "error", "message": "shop_id 格式错误"}), 400

        status = request.args.get('status', '').strip() or None
        page = max(1, int(request.args.get('page', 1)))
        page_size = max(1, min(100, int(request.args.get('page_size', 10))))

        result = _list_invoice_tasks(shop_id, status=status, page=page, page_size=page_size)

        for item in result['list']:
            item['created_at'] = item['created_at'].isoformat() if item['created_at'] else None
            item['completed_at'] = item['completed_at'].isoformat() if item['completed_at'] else None
            item['expired_at'] = item['expired_at'].isoformat() if item['expired_at'] else None
            if item['status'] == 'completed' and item['result_path']:
                item['download_url'] = f"/api/amazon/invoices/organize/tasks/{item['id']}/download"
            else:
                item['download_url'] = None

        return jsonify({"status": "success", "data": result})

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_invoice_export_bp.route('/amazon/invoices/organize/tasks/<task_id>', methods=['GET'])
@login_required
@permission_required('amazon_invoice_export:export')
def get_invoice_organize_task(task_id):
    """
    查询发票整理任务进度

    简介: 根据任务 ID 获取状态、进度、完成时间等信息，前端可轮询此接口。

    返回:
        { status, data: { task_id, status, progress, message, created_at, completed_at, download_url } }
    """
    try:
        task = _get_invoice_task(task_id)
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
            result['download_url'] = f"/api/amazon/invoices/organize/tasks/{task_id}/download"
        else:
            result['download_url'] = None

        return jsonify({"status": "success", "data": result})

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_invoice_export_bp.route('/amazon/invoices/organize/tasks/<task_id>/download', methods=['GET'])
@login_required
@permission_required('amazon_invoice_export:export')
def download_invoice_organize_task(task_id):
    """
    下载发票整理结果 zip

    简介: 任务完成后，下载包含所有货件 xlsx 的压缩包。

    详细:
      - 仅 completed 状态可下载
      - zip 内每个货件一个 xlsx 文件，文件名为 <shipment_id>.xlsx
    """
    try:
        task = _get_invoice_task(task_id)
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
            download_name=f"{task['inbound_plan_id']}_invoices.zip"
        )

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_invoice_export_bp.route('/amazon/invoices/organize/tasks/<task_id>', methods=['DELETE'])
@login_required
@permission_required('amazon_invoice_export:export')
def delete_invoice_organize_task(task_id):
    """
    删除发票整理任务

    简介: 删除指定任务及其关联的临时文件目录。
    """
    try:
        success = _delete_invoice_task_db(task_id)
        if not success:
            return jsonify({"status": "error", "message": "任务不存在"}), 404
        return jsonify({"status": "success", "message": "任务已删除"})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_invoice_export_bp.route('/amazon/invoices/organize/tasks/<task_id>/cancel', methods=['POST'])
@login_required
@permission_required('amazon_invoice_export:export')
def cancel_invoice_organize_task(task_id):
    """
    取消发票整理任务

    简介: 将 pending 状态的任务标记为 cancelled，已开始执行的任务不可取消。
    """
    try:
        success, message = _cancel_invoice_task_db(task_id)
        if not success:
            return jsonify({"status": "error", "message": message}), 400
        return jsonify({"status": "success", "message": "任务已取消"})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@amazon_invoice_export_bp.route('/amazon/invoices/organize/tasks/<task_id>/retry', methods=['POST'])
@login_required
@permission_required('amazon_invoice_export:export')
def retry_invoice_organize_task(task_id):
    """
    重试发票整理任务

    简介: 基于原任务参数创建新任务并提交，仅 failed 或 cancelled 状态可重试。

    返回:
        { status, message, data: { task_id } }   task_id 为新任务 ID
    """
    try:
        success, result = _retry_invoice_task_db(task_id)
        if not success:
            return jsonify({"status": "error", "message": result}), 400
        return jsonify({"status": "success", "message": "任务已重新提交", "data": {"task_id": result}})
    except ValueError:
        return jsonify(status='error',message='清关资料已变更，请新建任务重新选择'),400
    except Exception:
        return jsonify(status='error',message='重试失败，请核对任务'),500


# ============================================================
# 辅助函数 — 参数校验
# ============================================================

def _require_shop_id() -> int:
    """
    从请求参数中提取并校验 shop_id

    简介: 校验 shop_id 存在且为整数，否则抛出 ValueError。

    详细:
      - 从 GET 参数 `shop_id` 中获取
      - 为空或非整数时抛出带有中文提示的 ValueError
    """
    shop_id = request.args.get('shop_id', '').strip() or None
    if not shop_id:
        raise ValueError("缺少必要参数: shop_id")
    try:
        return int(shop_id)
    except ValueError:
        raise ValueError("shop_id 必须是整数")
