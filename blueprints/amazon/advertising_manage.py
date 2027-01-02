"""
CPC 广告管理 — HTTP 入口

前缀: /api/cpc

前端路由:
    - 广告活动 (campaigns)      - 广告组 (groups)
    - 广告位 (placements)        - 产品广告 (product-ads)
    - 关键词 (keywords)          - 投放 (targets)
    - 否定关键词 (negative-keywords) - 否定投放 (negative-targets)
    - 搜索词 (search-terms)      - 分日数据 (daily-data)
    - 广告结构 (structure)       - 创建向导 (create-campaign)

"""
import json
import time

import requests
from flask import Blueprint, request, jsonify, g

from services.advertising.scope import owns_entity, owns_groups
from services.advertising import negatives as ads_negatives
from services.advertising.history import service as ads_history
from services.advertising.creation import service as ads_creation
from functools import wraps
import uuid
from flask import make_response
from services.advertising.history import repository as repo
from blueprints.user_auth import login_required
from services.permissions.catalog import get_user_permission_codes
from services.cron_tasks.execution import resource_guard

from services.advertising.sync.scheduled import sync_all_shops

from services.advertising.creation import options
from services.advertising.reports import queries as reports_queries
from services.advertising import targets
from services.advertising import keywords
from services.advertising import products
from services.advertising import placements
from services.advertising import groups
from services.advertising import campaigns

from services.advertising.operations import _log_operation

advertising_manage_bp = Blueprint('advertising_manage', __name__, url_prefix='/api/cpc')


@advertising_manage_bp.before_request
def authorize_cpc():
    """覆盖所有 CPC 路由，在资源锁、写入审计和对外请求前校验。"""
    if request.method != 'OPTIONS':
        return _check_cpc_access()


@login_required
def _check_cpc_access():
    codes = set(get_user_permission_codes(request.current_user['id']))
    if 'amazon_listings:page' not in codes:
        return jsonify(status='error', message='没有 CPC 页面访问权限'), 403
    # 两个建议接口仅查询，其他非读取操作默认要求管理权限。
    read_only = request.method in ('GET', 'HEAD') or request.endpoint in {
        'advertising_manage.keyword_bid_recommendations',
        'advertising_manage.target_bid_recommendations',
    }
    if not read_only and 'cpc:manage' not in codes:
        return jsonify(status='error', message='当前仅可查看广告，修改与同步需要 CPC 广告管理权限'), 403
    action = request.endpoint.split('.')[-1]
    if action in {'list_search_terms', 'latest_report_date', 'get_daily_data', 'structure_tree',
                  'list_placements', 'get_change_history'}:
        # 不能让缺失、重复或无效的店铺号被解释为查询所有店铺。
        shops = request.args.getlist('shop_id')
        if (len(shops) != 1 or not shops[0].isascii() or not shops[0].isdigit()
                or len(shops[0]) > 10 or int(shops[0]) < 1):
            return jsonify(status='error', message='请选择一个有效的店铺'), 400
    if action in ('create_keywords','upload_keywords','keyword_bid_recommendations','create_targets'):
        body = request.form if action == 'upload_keywords' else request.get_json(silent=True)
        if not isinstance(body,dict):
            return jsonify(status='error',message='广告参数无效'),400
        if action == 'create_targets':
            rows = body.get('targets')
            if not isinstance(rows,list) or not all(isinstance(r,dict) for r in rows):
                return jsonify(status='error',message='投放列表无效'),400
            pairs = [(r.get('campaignId'),r.get('adGroupId')) for r in rows]
        else:
            pairs = [(body.get('campaign_id'),body.get('ad_group_id'))]
        if not owns_groups(body.get('shop_id'),pairs):
            return jsonify(status='error',message='广告组与店铺或活动不匹配，请刷新后重试'),403
    if action in {
            'update_campaign','update_placement_bid','update_ad_group','update_keyword','update_target','update_product_ad'}:
        body = request.get_json(silent=True)
        if not isinstance(body,dict) or not body.get('shop_id'):
            return jsonify(status='error',message='请指定店铺'),400
        for key, identifier in request.view_args.items():
            if not owns_entity(body['shop_id'],key,identifier):
                return jsonify(status='error',message='广告实体与店铺不匹配，请刷新后重试'),403



# =================================================================
#  前端路由 — 工具函数
# =================================================================

def track_write(function):
    @wraps(function)
    def tracked(*args, **kwargs):
        provided = request.headers.get('X-Request-ID')
        try:
            request_key = str(uuid.UUID(provided)) if provided else str(uuid.uuid4())
        except (ValueError, TypeError):
            return jsonify({'status': 'error', 'message': '请求标识无效'}), 400
        g.ads_history_active = True
        g.user_id = request.current_user['id']
        g.ads_history_request_key = request_key
        g.ads_history_calls = 0
        g.ads_history_accepted = 0
        g.ads_history_new = {}
        try:
            response = make_response(function(*args, **kwargs))
            body = response.get_json(silent=True)
            warning = g.get('ads_history_warning')
            if isinstance(body, dict):
                if response.status_code >= 400 and g.ads_history_accepted:
                    body['message'] = '部分操作已被平台接受，请先同步核实，不要重复提交。' + str(body.get('message', ''))[:300]
                if warning: body['history_warning'] = warning
                response.set_data(jsonify(body).get_data())
            return response
        except repo.HistoryError as exc:
            return jsonify({'status': 'error', 'message': str(exc)}), exc.code
        finally:
            g.ads_history_active = False
    return login_required(tracked)


# =================================================================
#  前端路由 — 投放
# =================================================================


@advertising_manage_bp.route('/targets/auto', methods=['GET'])
def list_auto_targets():
    return targets.list_targets(request.args, only_auto=True)


# =================================================================
#  前端路由 — 更改历史（本地查询，手动补查才访问平台）
# =================================================================

@advertising_manage_bp.route('/history', methods=['GET'])
@login_required
def get_change_history():
    try:
        data = ads_history.query(request.args)
        response = jsonify({'status': 'success', 'data': data})
        response.headers['Cache-Control'] = 'no-store'
        return response
    except ads_history.HistoryError as exc:
        return jsonify({'status': 'error', 'message': str(exc)}), exc.code
    except Exception:
        # 不向浏览器泄露凭证、连接信息或底层响应。
        return jsonify({'status': 'error', 'message': '读取更改历史失败，请稍后重试'}), 502


@advertising_manage_bp.route('/history/sync', methods=['POST'])
@login_required
def sync_change_history():
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify({'status': 'error', 'message': '请求须为JSON对象'}), 400
    try:
        data = ads_history.sync_scope(body)
        return jsonify({'status': 'success', 'data': data})
    except ads_history.HistoryError as exc:
        if getattr(exc, 'incident_observed', False):
            g.incident_observed = True
        return jsonify({'status': 'error', 'message': str(exc)}), exc.code
    except Exception:
        return jsonify({'status': 'error', 'message': '平台历史补查未完成，请刷新本地记录后核对'}), 502


# =================================================================
#  前端路由 — 否定关键词
# =================================================================

def _negative_failed_audit(ctx, kind, action, entity_id, message):
    """只记录已验证归属的写请求失败，审计异常不覆盖原错误。"""
    if ctx is None or action not in ("create", "update"):
        return
    try:
        _log_operation(ctx["shop_id"], ctx["campaign_id"],
                       "negative_keyword" if kind == "keywords" else "negative_target", entity_id or 0,
                       f'{ctx["scope"]} {action}: 失败或结果待确认', status=0, error_message=message[:2000])
    except Exception:
        pass


def _negative_http(kind, action, entity_id=None):
    """否定投放只处理 HTTP，身份、批次和持久化交由 Service。"""
    body = request.get_json(silent=True) if request.method != 'GET' else request.args
    if body is None or (request.method != 'GET' and not isinstance(body, dict)):
        return jsonify({"status": "error", "message": "请求须为 JSON 对象"}), 400
    ctx = None
    try:
        g.user_id = request.current_user["id"]
        items = body.get("keywords" if kind == "keywords" else "targets", [])
        first = items[0] if isinstance(items, list) and items and isinstance(items[0], dict) else {}
        ctx = ads_negatives.context(
            body.get("shop_id"), body.get("campaign_id") or first.get("campaignId"),
            body.get("ad_group_id") or first.get("adGroupId"), body.get("scope"))
        if action == "list":
            data = ads_negatives.list_local(kind, ctx, body.get("search", ""), body.get("state", "unarchived"),
                                           body.get("page", 1), body.get("page_size", 20))
        elif action == "refresh":
            data = {"synced": ads_negatives.refresh(kind, ctx)}
        else:
            data = (ads_negatives.create(kind, ctx, items) if action == "create" else
                    ads_negatives.update(kind, ctx, entity_id, body.get("state")))
            # 审计失败不能把已在 Amazon 成功的操作误报成“未执行”。
            try:
                _log_operation(ctx["shop_id"], ctx["campaign_id"],
                               "negative_keyword" if kind == "keywords" else "negative_target", entity_id or 0,
                               f'{ctx["scope"]} {action}: 成功 {data["success_count"]}，失败 {data["error_count"]}',
                               status=0 if data["error_count"] else 1,
                               error_message=json.dumps(data.get("errors", []), ensure_ascii=False)[:2000] or None)
            except Exception:
                data["audit_warning"] = "操作已执行，但本地审计保存失败"
        errors = data.get("error_count", 0)
        status = ("partial" if data.get("success_count") else "error") if errors else "success"
        return jsonify({"status": status, "data": data}), (422 if status == "error" else 200)
    except ads_negatives.NegativeError as exc:
        _negative_failed_audit(ctx, kind, action, entity_id, str(exc))
        return jsonify({"status": "error", "message": str(exc)}), exc.code
    except Exception:
        # 超时/未知异常不可诱导重发写操作，也不暴露连接或凭证细节。
        message = ("请求失败，请稍后同步核实；写操作结果可能尚未确认，请勿重复提交"
                   if action in ("create", "update") else "读取或同步失败，请稍后重试")
        _negative_failed_audit(ctx, kind, action, entity_id, message)
        return jsonify({"status": "error", "message": message}), 502


@advertising_manage_bp.route('/negative-keywords', methods=['GET'])
@login_required
def list_negative_keywords():
    return _negative_http("keywords", "list")


@advertising_manage_bp.route('/negative-keywords', methods=['POST'])
@track_write
def create_negative_keywords():
    return _negative_http("keywords", "create")


@advertising_manage_bp.route('/negative-keywords/<int:keyword_id>', methods=['PUT'])
@track_write
def update_negative_keyword(keyword_id):
    return _negative_http("keywords", "update", keyword_id)


@advertising_manage_bp.route('/negative-keywords/refresh', methods=['POST'])
@login_required
def refresh_negative_keywords():
    return _negative_http("keywords", "refresh")


@advertising_manage_bp.route('/negative-targets', methods=['GET'])
@login_required
def list_negative_targets():
    return _negative_http("targets", "list")


@advertising_manage_bp.route('/negative-targets', methods=['POST'])
@track_write
def create_negative_targets():
    return _negative_http("targets", "create")


@advertising_manage_bp.route('/negative-targets/<int:target_id>', methods=['PUT'])
@track_write
def update_negative_target(target_id):
    return _negative_http("targets", "update", target_id)


@advertising_manage_bp.route('/negative-targets/refresh', methods=['POST'])
@login_required
def refresh_negative_targets():
    return _negative_http("targets", "refresh")


# =================================================================
#  前端路由 — 创建广告活动向导
# =================================================================


@advertising_manage_bp.route('/create-campaign', methods=['POST'])
@login_required
def create_campaign_wizard():
    # 旧页面不能再进入不可恢复的串行创建；新版先保存创建记录，再逐步推进。
    return jsonify({'status': 'error', 'message': '创建流程已升级，请刷新页面后使用新版创建向导；未发送广告创建请求'}), 409


def _creation_response(callback):
    try:
        return jsonify({'status': 'success', 'data': callback()})
    except ads_creation.Error as exc:
        return jsonify({'status': 'error', 'message': str(exc)}), exc.code
    except (requests.RequestException, ads_negatives.NegativeError):
        return jsonify({'status': 'error', 'message': 'Amazon读取失败或限流，已有进度保留，请稍后重读；不要重复创建'}), 502
    except Exception:
        return jsonify({'status': 'error', 'message': '创建处理未完成，原进度保留；请先读取原记录，不要新建重复提交'}), 503


@advertising_manage_bp.route('/creation/meta', methods=['GET'])
@login_required
def creation_meta():
    return _creation_response(lambda: ads_creation.v.metadata(request.args.get('shop_id'), request.args.get('campaign_id')))


@advertising_manage_bp.route('/creation/products', methods=['GET'])
@login_required
def creation_products():
    return _creation_response(lambda: ads_creation.v.products(ads_creation.v.account(request.args.get('shop_id')),
                              request.args.get('search', ''), request.args.get('page', 1)))


@advertising_manage_bp.route('/creation/jobs', methods=['POST'])
@login_required
def creation_start():
    return _creation_response(lambda: ads_creation.start(request.get_json() or {}, request.current_user['id']))


@advertising_manage_bp.route('/creation/jobs', methods=['GET'])
@login_required
def creation_list():
    return _creation_response(lambda: ads_creation.recent_jobs(request.args.get('shop_id'), request.current_user['id']))


@advertising_manage_bp.route('/creation/jobs/<job_id>', methods=['GET'])
@login_required
def creation_get(job_id):
    return _creation_response(lambda: ads_creation.view(ads_creation.load(job_id,request.args.get('shop_id'),request.current_user['id'])[0]))


@advertising_manage_bp.route('/creation/jobs/<job_id>/run', methods=['POST'])
@track_write
def creation_run(job_id):
    body = request.get_json() or {}
    return _creation_response(lambda: ads_creation.run(job_id,body.get('shop_id'),request.current_user['id'],body.get('retry_failed') is True))


@advertising_manage_bp.route('/creation/jobs/<job_id>/repair', methods=['POST'])
@login_required
def creation_repair(job_id):
    body = request.get_json() or {}
    return _creation_response(lambda: ads_creation.repair(job_id,body.get('shop_id'),request.current_user['id'],body))


@advertising_manage_bp.route('/creation/jobs/<job_id>/resolve', methods=['POST'])
@login_required
def creation_resolve(job_id):
    body = request.get_json() or {}
    return _creation_response(lambda: ads_creation.resolve(job_id,body.get('shop_id'),request.current_user['id'],body))


# =================================================================
#  前端路由 — 实体同步
# =================================================================

@advertising_manage_bp.route('/entities/sync', methods=['POST'])
@login_required
@resource_guard('ads_entities')
def trigger_entity_sync():
    """同步当前页面明确选择的店铺/活动/组实体，不生成效果报表。"""
    from services.advertising.sync.service import sync
    t0 = time.time()
    try:
        result = sync(request.get_json(silent=True))
        return jsonify({"status": "success", "data": result, "total": result["total"],
                        "elapsed": round(time.time() - t0, 1)})
    except ads_negatives.NegativeError as exc:
        return jsonify({"status": "error", "message": str(exc)}), exc.code
    except Exception:
        return jsonify({"status": "error",
                        "message": "Amazon 实体读取未完成，本批数据未保存。请稍后重试；曝光、点击、花费报表不受影响。"}), 502


@advertising_manage_bp.route('/entities/sync-all', methods=['POST'])
@resource_guard('ads_entities')
def trigger_entity_sync_all():
    """一键同步所有店铺的全量广告实体"""
    t0 = time.time()
    results = sync_all_shops()
    elapsed = time.time() - t0
    total = sum(
        r["campaigns"] + r["ad_groups"] + r["product_ads"] +
        r["keywords"] + r["targets"] + r["neg_keywords"] + r["neg_targets"]
        for r in results
    )
    errors = [r for r in results if r.get("error")]
    print(f"[EntitySync] all shops 完成: {len(results)} shops, {total} 实体, {len(errors)} errors, 耗时 {elapsed:.1f}s")
    return jsonify({
        "status": "success",
        "data": {"shops": len(results), "total": total, "errors": len(errors), "results": results},
        "elapsed": round(elapsed, 1),
    })


@advertising_manage_bp.route('/campaigns/accounts', methods=['GET'])
def list_accounts():
    return campaigns.list_accounts()


@advertising_manage_bp.route('/campaigns', methods=['GET'])
def list_campaigns():
    return campaigns.list_campaigns(request.args)


@advertising_manage_bp.route('/campaigns/<int:campaign_id>', methods=['GET'])
def campaign_detail(campaign_id):
    return campaigns.campaign_detail(campaign_id, request.args)


@advertising_manage_bp.route('/campaigns/<int:campaign_id>', methods=['PUT'])
@track_write
def update_campaign(campaign_id):
    return campaigns.update_campaign(request.get_json(), campaign_id)


@advertising_manage_bp.route('/groups', methods=['GET'])
def list_ad_groups():
    return groups.list_ad_groups(request.args)


@advertising_manage_bp.route('/groups/<int:ad_group_id>', methods=['GET'])
def ad_group_detail(ad_group_id):
    return groups.ad_group_detail(ad_group_id, request.args)


@advertising_manage_bp.route('/groups/<int:ad_group_id>', methods=['PUT'])
@track_write
def update_ad_group(ad_group_id):
    return groups.update_ad_group(request.get_json(), ad_group_id)


@advertising_manage_bp.route('/placements', methods=['GET'])
def list_placements():
    return placements.list_placements(request.args)


@advertising_manage_bp.route('/campaigns/<int:campaign_id>/placement', methods=['PUT'])
@track_write
def update_placement_bid(campaign_id):
    return placements.update_placement_bid(request.get_json(), campaign_id)


@advertising_manage_bp.route('/product-ads', methods=['GET'])
def list_product_ads():
    return products.list_product_ads(request.args)


@advertising_manage_bp.route('/product-ads/<int:ad_id>', methods=['PUT'])
@track_write
def update_product_ad(ad_id):
    return products.update_product_ad(request.get_json(), ad_id)


@advertising_manage_bp.route('/keywords', methods=['GET'])
def list_keywords():
    return keywords.list_keywords(request.args)


@advertising_manage_bp.route('/keywords/<int:keyword_id>', methods=['PUT'])
@track_write
def update_keyword(keyword_id):
    return keywords.update_keyword(request.get_json(), keyword_id)


@advertising_manage_bp.route('/keywords/bid-recommendations', methods=['POST'])
def keyword_bid_recommendations():
    return keywords.keyword_bid_recommendations(request.get_json())


@advertising_manage_bp.route('/keywords/batch', methods=['POST'])
@track_write
def create_keywords():
    return keywords.create_keywords(request.get_json())


@advertising_manage_bp.route('/keywords/upload', methods=['POST'])
@track_write
def upload_keywords():
    return keywords.upload_keywords(request.form, request.files)


@advertising_manage_bp.route('/targets', methods=['GET'])
def list_targets(only_auto=False):
    return targets.list_targets(request.args, only_auto)


@advertising_manage_bp.route('/targets/<int:target_id>', methods=['PUT'])
@track_write
def update_target(target_id):
    return targets.update_target(request.get_json(), target_id)


@advertising_manage_bp.route('/targets/bid-recommendations', methods=['POST'])
def target_bid_recommendations():
    return targets.target_bid_recommendations(request.get_json())


@advertising_manage_bp.route('/targets/batch', methods=['POST'])
@track_write
def create_targets():
    return targets.create_targets(request.get_json())


@advertising_manage_bp.route('/search-terms', methods=['GET'])
def list_search_terms():
    return reports_queries.list_search_terms(request.args)


@advertising_manage_bp.route('/reports/latest-date', methods=['GET'])
def latest_report_date():
    return reports_queries.latest_report_date(request.args)


@advertising_manage_bp.route('/daily-data', methods=['GET'])
def get_daily_data():
    return reports_queries.get_daily_data(request.args)


@advertising_manage_bp.route('/structure/tree', methods=['GET'])
def structure_tree():
    return reports_queries.structure_tree(request.args)


@advertising_manage_bp.route('/create/portfolios', methods=['GET'])
@login_required
def create_portfolios():
    return options.create_portfolios(request.args)


@advertising_manage_bp.route('/create/products', methods=['GET'])
@login_required
def create_search_products():
    return options.create_search_products(request.args)
