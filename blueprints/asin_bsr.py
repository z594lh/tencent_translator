"""
ASIN BSR 监控模块
提供两个接口供家宽虚拟机上的爬虫脚本调用：
  1. GET  /api/bsr/asins   - 获取需要抓取 BSR 的 ASIN 列表
  2. POST /api/bsr/reports - 接收爬虫推送的 BSR 抓取结果并写入 asin_bsr_records

认证: 请求头 X-API-Key，值配置在 .env 的 BSR_API_KEY
"""
import os

from flask import Blueprint, request, jsonify
from functools import wraps

from dotenv import load_dotenv


from services.listings import rank_feed

asin_bsr_bp = Blueprint('asin_bsr', __name__, url_prefix='/api')

load_dotenv(override=True)
BSR_API_KEY = os.getenv("BSR_API_KEY", "")


def bsr_api_key_required(f):
    """校验 X-API-Key 请求头"""
    @wraps(f)
    def decorated_function(*args, **kwargs):
        key = request.headers.get('X-API-Key', '')
        if not BSR_API_KEY:
            return jsonify({"status": "error", "message": "服务端未配置 BSR_API_KEY"}), 500
        if key != BSR_API_KEY:
            return jsonify({"status": "error", "message": "API Key 无效"}), 401
        return f(*args, **kwargs)
    return decorated_function


@asin_bsr_bp.route('/bsr/asins', methods=['GET'])
@bsr_api_key_required
def get_bsr_asin_list():
    return rank_feed.get_bsr_asin_list(request.args)


@asin_bsr_bp.route('/bsr/reports', methods=['POST'])
@bsr_api_key_required
def push_bsr_reports():
    return rank_feed.push_bsr_reports(request.get_json)
