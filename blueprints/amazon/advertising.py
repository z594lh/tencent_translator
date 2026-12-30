"""广告授权、账户选择、报告请求及状态查询。"""
from urllib.parse import urlencode

from core.validation import positive_id, DomainError
from services.advertising import profiles
from services.business_reports.calendar import closed_day
from flask import Blueprint, request, jsonify
from html import escape
from services.permissions import ads_authorization

from blueprints.user_auth import login_required, permission_required
from services.cron_tasks.execution import resource_guard
from services.shops.repository import get_shop_by_id
from services.shops.credentials import AuthorizationError, ads_oauth_credentials, callback_url
from services.advertising.reports.service import run_ads_sync
from services.advertising.reports.repository import report_status

advertising_bp = Blueprint('advertising', __name__, url_prefix='/api')


# ==================== 常量 ====================

ADS_SCOPE = "profile advertising::campaign_management"
ADS_CONSENT_URLS = {
    "na": "https://www.amazon.com/ap/oa",
    "eu": "https://eu.account.amazon.com/ap/oa",
    "fe": "https://apac.account.amazon.com/ap/oa",
}
_STATE_MAX_AGE = 1800


# ==================== 工具 ====================

@advertising_bp.after_request
def authorization_headers(response):
    if request.endpoint in ('advertising.ads_authorize_url', 'advertising.ads_callback',
                            'advertising.ads_list_profiles', 'advertising.ads_set_profile'):
        response.headers['Cache-Control'] = 'private, no-store'
        response.headers['Referrer-Policy'] = 'no-referrer'
    return response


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
    redirect = callback_url()
    if not redirect:
        return jsonify(status='error',message='请管理员配置本企业的广告回调地址 AMAZON_ADS_REDIRECT_URI'),400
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
    state = ads_authorization.issue(request.current_user['id'], shop, _STATE_MAX_AGE, creds)
    url = f"{consent_base}?{urlencode({'client_id':creds['client_id'],'scope':ADS_SCOPE,'response_type':'code','redirect_uri':redirect,'state':state})}"
    return jsonify(status='success', data=dict(authorize_url=url, redirect_uri=redirect,
                   expires_in=_STATE_MAX_AGE, tip='请在已登录本企业卖家账号的浏览器中打开'))


@advertising_bp.route('/amazon/ads/callback', methods=['GET'])
def ads_callback():
    state = request.args.get('state')
    result = ads_authorization.consume(state)
    if not result:
        return _html(False, "授权链接无效、已使用或权限已变化，请重新发起。")
    if request.args.get('error') or not request.args.get('code'):
        return _html(False, "未完成授权，原配置保持不变。如需继续，请重新生成链接。")
    entry, shop = result
    try:
        redirect = callback_url()
        if not redirect:
            return _html(False, '请管理员核对本企业的广告回调地址')
        profiles.complete(entry, shop, request.args['code'], redirect)
    except (AuthorizationError, DomainError) as exc:
        return _html(False, str(exc))
    return _html(True, f"店铺「{shop['shop_name']}」已核对卖家与站点，并绑定广告账户。")


@advertising_bp.route('/amazon/ads/profiles', methods=['GET'])
@login_required
@permission_required('shops:edit')
def ads_list_profiles():
    return _profiles(request.args)


@advertising_bp.route('/amazon/ads/profile', methods=['POST'])
@login_required
@permission_required('shops:edit')
def ads_set_profile():
    return _profiles(request.get_json(silent=True), save=True)


def _profiles(body, save=False):
    try:
        if not isinstance(body, dict):
            raise DomainError('请提供店铺与账户')
        shop_id = positive_id(body.get('shop_id'), '店铺 ID')
        pid = str(body.get('profile_id') or '').strip() if save else None
        if save and not pid:
            raise DomainError('请选择广告账户')
        rows = profiles.inspect_accounts(shop_id, request.current_user['id'], pid)
        return jsonify(status='success', message='广告账户已绑定' if save else '查询成功', data=rows)
    except AuthorizationError as exc:
        return jsonify(status='error', message=str(exc)), 400
    except DomainError as exc:
        return jsonify(status='error', message=str(exc)), exc.status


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
