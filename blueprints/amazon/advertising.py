"""广告授权、账户选择、报告请求及状态查询。"""
import os
from urllib.parse import urlencode

from integrations.amazon.ads import exchange_authorization_code
from services.advertising.profiles import try_autofill_profile
from services.business_reports.calendar import closed_day
from flask import Blueprint, request, jsonify
from html import escape
from services.permissions import ads_authorization

from blueprints.user_auth import login_required, permission_required
from services.shops.repository import set_ads_profile
from services.cron_tasks.execution import resource_guard
from services.shops.repository import get_shop_by_id
from services.shops.credentials import AuthorizationError, ads_oauth_credentials
from services.advertising.reports.service import run_ads_sync
from services.advertising.reports.repository import report_status

advertising_bp = Blueprint('advertising', __name__, url_prefix='/api')


# ==================== 常量 ====================

ADS_REDIRECT_URI = os.getenv(
    "AMAZON_ADS_REDIRECT_URI",
    "https://api.zhongyuwen.cn/api/amazon/ads/callback",
)
ADS_SCOPE = "profile advertising::campaign_management"
ADS_CONSENT_URLS = {
    "na": "https://www.amazon.com/ap/oa",
    "eu": "https://eu.account.amazon.com/ap/oa",
    "fe": "https://apac.account.amazon.com/ap/oa",
}
_STATE_MAX_AGE = 1800


# ==================== 工具 ====================

def _html(success, message):
    message = escape(message)
    color = "#16a34a" if success else "#dc2626"
    title = "授权成功" if success else "授权失败"
    body = f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Amazon 广告授权</title></head>
<body style="font-family:system-ui,sans-serif;background:#f8fafc;margin:0;padding:48px 16px;text-align:center;">
<div style="max-width:480px;margin:0 auto;background:#fff;border-radius:12px;padding:32px;box-shadow:0 1px 6px rgba(0,0,0,.08);">
<h2 style="color:{color};margin:0 0 12px;">{title}</h2>
<p style="color:#334155;line-height:1.6;">{message}</p>
<p style="color:#94a3b8;font-size:13px;margin-top:24px;">可关闭本页面，返回系统继续操作。</p>
</div></body></html>"""
    return body, (200 if success else 400), {"Content-Type": "text/html; charset=utf-8"}


# ==================== OAuth 路由 ====================

@advertising_bp.route('/amazon/ads/authorize-url', methods=['GET'])
@login_required
@permission_required('shops:edit')
def ads_authorize_url():
    shop_id = request.args.get('shop_id', '').strip()
    if not shop_id:
        return jsonify({"status": "error", "message": "缺少 shop_id"}), 400
    try: shop_id = int(shop_id)
    except ValueError: return jsonify({"status": "error", "message": "shop_id 必须是整数"}), 400
    shop = get_shop_by_id(shop_id)
    if not shop: return jsonify({"status": "error", "message": "店铺不存在"}), 404
    try:
        creds = ads_oauth_credentials(shop)
    except AuthorizationError as exc:
        return jsonify(status="error", message=str(exc)), 400
    consent_base = ADS_CONSENT_URLS[shop["region"].lower()]
    state = ads_authorization.issue(request.current_user['id'], shop, _STATE_MAX_AGE)
    url = f"{consent_base}?{urlencode({'client_id':creds['client_id'],'scope':ADS_SCOPE,'response_type':'code','redirect_uri':ADS_REDIRECT_URI,'state':state})}"
    return jsonify({"status": "success", "data": {"authorize_url": url, "redirect_uri": ADS_REDIRECT_URI, "expires_in": _STATE_MAX_AGE, "tip": "请将此链接复制到已登录 Amazon 账号的紫鸟浏览器中打开"}})


@advertising_bp.route('/amazon/ads/callback', methods=['GET'])
def ads_callback():
    error = request.args.get('error')
    if error: return _html(False, f"授权被拒绝: {error} {request.args.get('error_description','')}")
    code, state = request.args.get('code'), request.args.get('state')
    if not code or not state: return _html(False, "缺少 code 或 state 参数。")
    result = ads_authorization.consume(state)
    if not result: return _html(False, "授权链接无效、已使用或权限已变化，请重新发起。")
    data, shop = result
    try:
        creds = ads_oauth_credentials(shop)
    except AuthorizationError as exc:
        return _html(False, str(exc))
    try:
        rt = exchange_authorization_code(code, ADS_REDIRECT_URI, creds)
    except Exception: return _html(False, "换取广告授权失败，请重新发起。")
    if not rt: return _html(False, "未返回 refresh_token。")
    if not ads_authorization.save_token(data, rt):
        return _html(False, "人员权限或店铺信息已变化，未保存授权，请重新发起。")
    return _html(True, f"店铺「{shop.get('shop_name')}」广告 API 授权成功。" + try_autofill_profile(data, rt))


@advertising_bp.route('/amazon/ads/profiles', methods=['GET'])
@login_required
@permission_required('shops:edit')
def ads_list_profiles():
    shop_id = request.args.get('shop_id', '').strip()
    if not shop_id: return jsonify({"status":"error","message":"缺少 shop_id"}), 400
    try: shop_id = int(shop_id)
    except ValueError: return jsonify({"status":"error","message":"shop_id 必须是整数"}), 400
    from services.shops.clients import get_ads_api_client as _get_ac
    try:
        profiles = _get_ac(shop_id).list_profiles() or []
        return jsonify({"status":"success","data":profiles})
    except ValueError as e: return jsonify({"status":"error","message":str(e)}), 400
    except Exception:
        return jsonify(status='error', message='获取广告账户失败，请检查店铺授权'), 500


@advertising_bp.route('/amazon/ads/profile', methods=['POST'])
@login_required
@permission_required('shops:edit')
def ads_set_profile():
    body = request.get_json() or {}
    shop_id = body.get('shop_id'); pid = (str(body.get('profile_id') or '')).strip()
    if not shop_id or not pid: return jsonify({"status":"error","message":"shop_id 和 profile_id 不能为空"}), 400
    try: shop_id = int(shop_id)
    except (ValueError,TypeError): return jsonify({"status":"error","message":"shop_id 必须是整数"}), 400
    if not get_shop_by_id(shop_id): return jsonify({"status":"error","message":"店铺不存在"}), 404
    set_ads_profile(shop_id, pid)
    return jsonify({"status":"success","message":"ads_profile_id 已更新"})


# ==================== 广告数据同步（核心逻辑，供路由和 cron 公用）====================


# ==================== 同步触发路由 ====================

@advertising_bp.route('/amazon/ads/reports/sync', methods=['POST'])
@login_required
@permission_required('shops:edit')
@resource_guard('reporting')
def trigger_sync():
    data = request.get_json() or {}
    shop_id = data.get('shop_id')
    if not shop_id: return jsonify({"status":"error","message":"缺少 shop_id"}), 400
    try: shop_id = int(shop_id)
    except (ValueError,TypeError): return jsonify({"status":"error","message":"shop_id 必须是整数"}), 400
    date_str = data.get('date') or str(closed_day())
    force = data.get('force', False)
    return jsonify({"status":"success","data":run_ads_sync(shop_id, date_str, force_refresh=force)})


@advertising_bp.route('/amazon/ads/reports/sync-all', methods=['POST'])
@login_required
@permission_required('shops:edit')
@resource_guard('reporting')
def trigger_sync_all():
    from services.shops.repository import get_all_active_shops
    data = request.get_json() or {}
    date_str = data.get('date') or str(closed_day())
    force = data.get('force', False)
    results = []
    for s in get_all_active_shops():
        results.append(run_ads_sync(s['id'], date_str, force_refresh=force))
    return jsonify({"status":"success","data":results})


@advertising_bp.route('/amazon/ads/reports/status', methods=['GET'])
@login_required
@permission_required('shops:edit')
def ads_sync_status():
    shop_id = request.args.get('shop_id','').strip()
    date_str = request.args.get('date','').strip()
    if not shop_id or not date_str: return jsonify({"status":"error","message":"shop_id 和 date 不能为空"}), 400
    try: shop_id = int(shop_id)
    except ValueError: return jsonify({"status":"error","message":"shop_id 必须是整数"}), 400
    return report_status(shop_id, date_str)
