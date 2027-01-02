"""
Amazon Listing 模块（多店铺支持版）
提供 Listing 抓取、上架、修改、删除路由
以及数据库同步、分页查询（供前端展示）

上架/修改时图片 URL 通过阿里云 OSS 上传服务获取

工作台列表允许 shop_id=all，操作接口仍要求具体店铺。
"""

from flask import Blueprint, request, jsonify
from blueprints.user_auth import login_required, permission_required
from services.cron_tasks.execution import resource_guard
from services.listings import competitors as listing_competitors
from services.selling_prices import promotion_view
from pymysql import MySQLError
from services.listings import pricing
from services.listings import text as text_editor
from services.listings import image as image_editor
from services.listing_images import uploads as image_uploads
from services.listings import history as listing_history


from services.listings import media
from services.listings import catalog
from services.listings import management
from services.listings import refresh, jobs
from services.cron_tasks.repository import TaskError
from services.listings import queries as listings_queries

amazon_listing_bp = Blueprint('amazon_listing', __name__, url_prefix='/api')


from services.shops.scope import _require_shop_id, _require_shop_id_from_body

# ========================
# 路由：数据库查询（前端展示用）
# ========================

@amazon_listing_bp.get('/amazon/listing-promotions')
@login_required
@permission_required('amazon_listings:page')
def get_listing_promotions():
    """读取本地促销快照，不触发外部采集。"""
    try:
        shop_id = _require_shop_id(request.args)
        sku = request.args.get('sku') or None
        if shop_id <= 0 or (sku and len(sku) > 255):
            return jsonify(status='error', message='店铺或SKU参数无效'), 400
        result = promotion_view.read(shop_id, sku)
    except LookupError as exc:
        return jsonify(status='error', message=str(exc)), 404
    except MySQLError as exc:
        if exc.args and exc.args[0] == 1146:
            return jsonify(status='error', message='促销数据表尚未部署，请联系管理员'), 503
        return jsonify(status='error', message='暂时无法读取促销资料，请稍后重试'), 503
    except ValueError as exc:
        if str(exc) == 'selling_price_scope_mismatch':
            return jsonify(status='error', message='店铺未启用或未配置凭证组'), 404
        if str(exc).startswith(('缺少必要参数', 'shop_id 必须')):
            return jsonify(status='error', message=str(exc)), 400
        return jsonify(status='error', message='暂时无法读取促销资料，请稍后重试'), 503
    response = jsonify(status='success', data=result)
    response.headers['Cache-Control'] = 'no-store'
    return response

@amazon_listing_bp.route('/amazon/listings/<path:sku>/change-history', methods=['GET'])
@amazon_listing_bp.route('/amazon/listings/<path:sku>/change-history/<int:history_id>', methods=['GET'])
@login_required
@permission_required('amazon_listings:page')
def get_listing_change_history(sku, history_id=None):
    return _pricing_response(lambda: listing_history.query(_require_shop_id(request.args), sku, request.args, history_id))


def _competitor_permissions():
    """沿用Listing编辑和采集配置权限，采集管理的admin兜底与原配置页一致。"""
    from services.permissions.catalog import get_user_permission_codes
    from services.permissions.catalog import check_admin_role
    codes=set(get_user_permission_codes(request.current_user['id']))
    return {'can_edit':'amazon_listings:edit' in codes,
            'can_collect':'system:sellersprite_config' in codes or check_admin_role(request.current_user['id'])}


@amazon_listing_bp.route('/amazon/listings/<path:sku>/competitors', methods=['GET'])
@login_required
@permission_required('amazon_listings:page')
def get_listing_competitors(sku):
    """读取当前店铺Listing的竞品快照及服务端能力，不触发采集。"""
    try:
        result=listing_competitors.read(_require_shop_id(request.args),sku)
        result['capabilities']=_competitor_permissions()
        response=jsonify(status='success',data=result)
        response.headers['Cache-Control']='no-store'
        return response
    except listing_competitors.Error as exc:return jsonify(status='error',message=str(exc)),exc.code
    except ValueError as exc:return jsonify(status='error',message=str(exc)),400
    except Exception:return jsonify(status='error',message='读取竞品绑定失败，请核对上线SQL或稍后重试'),503


@amazon_listing_bp.route('/amazon/listings/<path:sku>/competitors', methods=['PUT'])
@login_required
@permission_required('amazon_listings:edit')
def save_listing_competitors(sku):
    """保存竞品；勾选采集时额外校验原采集权限，关系和配置共同提交。"""
    try:
        data=request.get_json(silent=True)
        if not isinstance(data,dict) or (request.content_length or 0)>32768:raise listing_competitors.Error('请提交不超过32KB的JSON对象')
        result=listing_competitors.save(_require_shop_id_from_body(data),sku,data,request.current_user,_competitor_permissions()['can_collect'])
        return jsonify(status='success',data=result)
    except listing_competitors.Error as exc:return jsonify(status='error',message=str(exc)),exc.code
    except ValueError as exc:return jsonify(status='error',message=str(exc)),400
    except Exception:return jsonify(status='error',message='竞品绑定未能保存，请刷新核对，勿反复提交'),503


# ========================
# 路由：SP-API 直连操作
# ========================


@amazon_listing_bp.route('/amazon/listings/<sku>/text-editor', methods=['GET', 'POST'])
@login_required
@permission_required('amazon_listings:edit')
def listing_text_editor(sku):
    if request.method == 'GET':
        return _pricing_response(text_editor.get_editor, request.args.get('shop_id'), sku)
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({'status': 'error', 'message': '文字编辑请求须为JSON对象'}), 400
    return _pricing_response(text_editor.submit_editor, data.get('shop_id'), sku, data)


@amazon_listing_bp.route('/amazon/listings/<sku>/text-editor/verify', methods=['POST'])
@login_required
@permission_required('amazon_listings:edit')
def verify_listing_text(sku):
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({'status': 'error', 'message': '文字核对请求须为JSON对象'}), 400

    def verify():
        result, raw, ctx = text_editor.verify_editor(data.get('shop_id'), sku, data.get('verification_token'))
        try:
            text_editor.cache_text(ctx, raw)
        except Exception:
            result['cache_warning'] = '平台回读已完成，但本地文字缓存更新失败；请稍后重读核对，勿重复提交'
        return result

    return _pricing_response(verify)


@amazon_listing_bp.route('/amazon/listings/<sku>/image-editor', methods=['GET', 'POST'])
@login_required
@permission_required('amazon_listings:edit')
def listing_image_editor(sku):
    if request.method == 'GET':
        return _pricing_response(image_editor.get_editor, request.args.get('shop_id'), sku)
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({'status': 'error', 'message': '图片编辑请求须为JSON对象'}), 400
    return _pricing_response(image_editor.submit_editor, data.get('shop_id'), sku, data)


@amazon_listing_bp.route('/amazon/listings/<sku>/image-editor/verify', methods=['POST'])
@login_required
@permission_required('amazon_listings:edit')
def verify_listing_images(sku):
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({'status': 'error', 'message': '图片核对请求须为JSON对象'}), 400
    return _pricing_response(image_editor.verify_editor, data.get('shop_id'), sku, data.get('verification_token'))


@amazon_listing_bp.route('/amazon/listings/<sku>/image-editor/catalog', methods=['GET'])
@login_required
@permission_required('amazon_listings:edit')
def listing_catalog_images(sku):
    return _pricing_response(image_editor.get_catalog, request.args.get('shop_id'), sku)


def _pricing_response(function, *args):
    """编辑业务错误单独响应，禁止向页面输出上游认证信息或原始请求。"""
    try:
        body, code = {'status': 'success', 'data': function(*args)}, 200
    except (pricing.PricingError, listing_history.HistoryError) as exc:
        body, code = {'status': 'error', 'message': str(exc), 'data': exc.details}, exc.code
    except ValueError:
        body, code = {'status': 'error', 'message': '编辑请求参数无效，请核对店铺及请求格式'}, 400
    except Exception:
        body, code = {'status': 'error', 'message': '平台读取或核对未完成，请稍后只读核对；不要重复提交修改'}, 502
    response = jsonify(body)
    response.status_code = code
    response.headers['Cache-Control'] = 'no-store'
    return response


@amazon_listing_bp.route('/amazon/listings/<sku>/pricing', methods=['GET'])
@login_required
@permission_required('amazon_listings:edit')
def get_listing_pricing(sku):
    return _pricing_response(lambda: pricing.get_pricing(
        _require_shop_id(request.args), sku, refresh=request.args.get('refresh') == '1'))


@amazon_listing_bp.route('/amazon/listings/<sku>/pricing', methods=['POST'])
@login_required
@permission_required('amazon_listings:edit')
def submit_listing_pricing(sku):
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({'status': 'error', 'message': '价格请求须为JSON对象'}), 400
    return _pricing_response(lambda: pricing.submit_pricing(data.get('shop_id'), sku, data))


@amazon_listing_bp.route('/amazon/listings/<sku>/pricing/verify', methods=['POST'])
@login_required
@permission_required('amazon_listings:edit')
def verify_listing_pricing(sku):
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({'status': 'error', 'message': '核对请求须为JSON对象'}), 400
    return _pricing_response(lambda: pricing.verify_pricing(data.get('shop_id'), sku, data.get('verification_token')))


@amazon_listing_bp.route('/amazon/listings/<sku>/language', methods=['PATCH'])
@login_required
@permission_required('amazon_listings:edit')
def switch_listing_language(sku):
    # 旧入口曾PUT整份属性并伪造本地语言；改走有版本和回读保护的文字编辑。
    return jsonify({"status": "error", "message": "请使用新版文字语言编辑，逐项核对后提交；旧整份覆盖入口已停止"}), 409


@amazon_listing_bp.route('/amazon/listings/upload-image/<action>', methods=['POST'])
@login_required
@permission_required('amazon_listings:upload_image')
def direct_listing_image_upload(action):
    """只处理直传授权和确认；大原图不通过Web请求体中转。"""
    if action not in ('prepare', 'complete'):
        return jsonify({'status': 'error', 'message': '上传操作不存在'}), 404
    if request.content_length is not None and request.content_length > 16384:
        return jsonify({'status': 'error', 'message': '直传接口只接收图片参数，不接收图片文件'}), 413
    try:
        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            raise ValueError('上传参数须为对象')
        if action == 'prepare':
            result = image_uploads.prepare(data.get('shop_id'), data.get('sku', ''), data)
        else:
            result = image_uploads.complete(data.get('shop_id'), data.get('sku', ''), data.get('ticket'))
        return jsonify({'status': 'success', 'data': result})
    except pricing.PricingError as exc:
        return jsonify({'status': 'error', 'message': str(exc)}), exc.code
    except ValueError as exc:
        return jsonify({'status': 'error', 'message': str(exc)}), 400
    except Exception as exc:
        print(f'[Listing Image Direct] action={action} error_type={type(exc).__name__}', flush=True)
        return jsonify({'status': 'error', 'message': '图片存储或校验暂未完成，请重试；已有原图会自动核对复用'}), 502


@amazon_listing_bp.route('/amazon/listings/upload-image', methods=['POST'])
@login_required
@permission_required('amazon_listings:upload_image')
def upload_listing_image():
    # 旧缓存前端明确要求刷新，不再走跨境中转并反复生成随机版本。
    return jsonify({'status': 'error', 'message': '图片上传已升级，请刷新页面后重新选择图片，使用新版直传'}), 410


# 商品列表和明细
@amazon_listing_bp.route('/amazon/listings', methods=['GET'])
@login_required
@permission_required('amazon_listings:page')
def get_listings():
    from services.permissions.catalog import get_user_permission_codes
    actor = request.current_user['id']
    can_price = (request.args.get('workspace') == '1' and request.args.get('suggest') != '1'
                 and 'pricing:calculate' in get_user_permission_codes(actor))
    return listings_queries.get_listings(request.args, actor, can_price=can_price)


@amazon_listing_bp.route('/amazon/listings/<sku>', methods=['GET'])
@login_required
@permission_required('amazon_listings:page')
def get_listing_detail(sku):
    return listings_queries.get_listing_detail(request.args, sku)


@amazon_listing_bp.route('/amazon/listings/<sku>/bsr-trend', methods=['GET'])
@login_required
@permission_required('amazon_listings:page')
def get_listing_bsr_trend(sku):
    return listings_queries.get_listing_bsr_trend(request.args, sku)


@amazon_listing_bp.post('/amazon/sync/listings/jobs')
@login_required
@permission_required('amazon_listings:page')
@permission_required('amazon_listings:sync')
def start_listing_job():
    body = request.get_json(silent=True) or {}
    if not isinstance(body, dict) or set(body) != {'shop_id', 'request_id'}:
        return jsonify(status='error', message='单店同步参数无效'), 400
    try:
        data = jobs.start(_require_shop_id_from_body(body), request.current_user, body['request_id'])
        return jsonify(status='success', data=data)
    except (TaskError, ValueError) as exc:
        return jsonify(status='error', message=str(exc)), getattr(exc, 'status', 400)


@amazon_listing_bp.get('/amazon/sync/listings/jobs/<int:run_id>')
@login_required
@permission_required('amazon_listings:page')
@permission_required('amazon_listings:sync')
def listing_job_status(run_id):
    try:
        data = jobs.status(run_id, request.current_user, _require_shop_id(request.args))
        return jsonify(status='success', data=data)
    except (TaskError, ValueError) as exc:
        return jsonify(status='error', message=str(exc)), getattr(exc, 'status', 400)


@amazon_listing_bp.route('/amazon/sync/listings', methods=['POST'])
@login_required
@permission_required('amazon_listings:sync')
@resource_guard('task_listing')
def sync_listings():
    return refresh.sync_listings(request.get_json)


@amazon_listing_bp.route('/amazon/listings/<sku>/sync', methods=['POST'])
@login_required
@permission_required('amazon_listings:sync')
@resource_guard('task_listing')
def sync_single_listing(sku):
    return refresh.sync_single_listing(request.get_json, sku)


@amazon_listing_bp.route('/amazon/listings/<sku>/sync-to-product', methods=['POST'])
@login_required
@permission_required('amazon_listings:sync')
def sync_listing_to_product(sku):
    return refresh.sync_listing_to_product(request.get_json, sku)


@amazon_listing_bp.route('/amazon/listings/<sku>/sync-to-variants', methods=['POST'])
@login_required
@permission_required('amazon_listings:edit')
def sync_fields_to_variants(sku):
    return refresh.sync_fields_to_variants(request.get_json, sku)


@amazon_listing_bp.route('/amazon/listings/spapi/<sku>', methods=['GET'])
@login_required
@permission_required('amazon_listings:page')
def get_listing_detail_spapi(sku):
    return management.get_listing_detail_spapi(request.args, sku)


@amazon_listing_bp.route('/amazon/listings', methods=['POST'])
@login_required
@permission_required('amazon_listings:create')
def create_listing():
    return management.create_listing(request.get_json)


@amazon_listing_bp.route('/amazon/listings/<sku>', methods=['PUT'])
@login_required
@permission_required('amazon_listings:edit')
def update_listing(sku):
    return management.update_listing(request.get_json, sku)


@amazon_listing_bp.route('/amazon/listings/<sku>', methods=['PATCH'])
@login_required
@permission_required('amazon_listings:edit')
def patch_listing(sku):
    return management.patch_listing(request.get_json, sku)


@amazon_listing_bp.route('/amazon/listings/<sku>', methods=['DELETE'])
@login_required
@permission_required('amazon_listings:delete')
def delete_listing(sku):
    return management.delete_listing(request.args, sku)


@amazon_listing_bp.route('/amazon/catalog/search', methods=['GET'])
@login_required
@permission_required('amazon_listings:page')
def search_catalog():
    return catalog.search_catalog(request.args)


@amazon_listing_bp.route('/amazon/product-types/search', methods=['GET'])
@login_required
@permission_required('amazon_listings:page')
def search_product_types():
    return catalog.search_product_types(request.args)


@amazon_listing_bp.route('/amazon/product-types/<product_type>/schema', methods=['GET'])
@login_required
@permission_required('amazon_listings:page')
def get_product_type_schema(product_type):
    return catalog.get_product_type_schema(request.args, product_type)


@amazon_listing_bp.route('/amazon/listings/delete-image', methods=['DELETE'])
@login_required
@permission_required('amazon_listings:delete_image')
def delete_listing_image():
    return media.delete_listing_image(request.get_json)


@amazon_listing_bp.route('/amazon/listings/cleanup-images', methods=['POST'])
@login_required
@permission_required('amazon_listings:delete_image')
def cleanup_listing_images():
    return media.cleanup_listing_images(request.get_json)
