"""复用 Cron Worker 的单店只读拉取，不接受客户端指定的脚本、锁或执行身份。"""
import json
import uuid

from services.cron_tasks import catalog, repository as repo, service
from services.cron_tasks.locking import identity, is_busy
from services.listings.sync import _sync_listings
from services.shops.repository import get_shop_by_id
from services.permissions.shop_scope import resolve
from services.permissions.authority import active_codes


def _scope(shop_id):
    shop = get_shop_by_id(shop_id)
    if not shop or not shop['status']:
        raise repo.TaskError('店铺不可用', 404)
    return {'shop_id': shop_id, 'marketplace_id': shop['marketplace_id'], 'seller_id': shop['seller_id'],
            'credential_group_id': shop['credential_group_id'], 'region': shop['region'].strip().lower()}


def _read(row, actor_id, shop_id):
    if not row or row['actor_id'] != actor_id or row['task_id'] != 'listing' or not row.get('listing_scope'):
        raise repo.TaskError('同步记录不存在', 404)
    scope = json.loads(row['listing_scope'])
    if scope['shop_id'] != shop_id:
        raise repo.TaskError('店铺不一致', 409)
    return {'id': row['id'], 'shop_id': shop_id, 'status': row['status'],
            'progress': scope.get('progress', {}), 'summary': row['summary']}


def status(run_id, actor, shop_id):
    return _read(repo.get_run(run_id), actor['id'], shop_id)


def start(shop_id, actor, request_id):
    if not isinstance(request_id, str) or str(uuid.UUID(request_id)) != request_id:
        raise ValueError('请求编号格式错误')
    scope = _scope(shop_id)
    if not catalog.supported():
        # Windows 没有 Linux Cron Worker，沿用本地同步调用。
        result = _sync_listings(shop_id, expected_scope=scope, sync_products_async=False)
        if result.get('error'):
            raise repo.TaskError('本地同步未完成，请核对服务日志', 502)
        return {'status': 'finished', 'shop_id': shop_id, 'progress': _totals(result)}
    existing = repo.duplicate(actor['id'], request_id, 'listing')
    if existing:
        return _read(existing, actor['id'], shop_id)
    discovery = service.manual_gate()
    task = catalog.get_task('listing')
    if not task.manual or not any(t['task_id'] == task.id and t['managed'] for t in discovery['tasks']):
        raise repo.TaskError('Listing 定时任务未接入统一执行服务')
    if is_busy(task.group):
        raise repo.TaskError('正在进行其他 Listing 同步')
    row = repo.submit(task, actor, request_id, *identity(), listing_scope=json.dumps(scope))
    return _read(row, actor['id'], shop_id)


def _totals(result):
    return {k: result.get(k, 0) for k in ('total_fetched', 'synced_count', 'new_listings', 'deleted_listings', 'product_failures')}


def execute(run_id):
    row = repo.get_run(run_id)
    if not row or row['task_id'] != 'listing' or row['status'] != 'running' or not row.get('listing_scope'):
        raise ValueError('无效的单店同步任务')
    scope = json.loads(row['listing_scope'])

    def authorize():
        with repo.transaction() as cur:
            resolve(cur,row['actor_id']).require(scope['shop_id'])
            if not {'amazon_listings:page','amazon_listings:sync'} <= active_codes(cur,row['actor_id']):
                raise repo.TaskError('发起人已无 Listing 同步权限',403)

    authorize()
    if scope != _scope(scope['shop_id']):
        raise ValueError('店铺绑定已变化')

    def update(progress):
        with repo.transaction() as cur:
            cur.execute("""UPDATE cron_task_runs SET listing_scope=%s
                           WHERE id=%s AND task_id='listing' AND status='running'""",
                        (json.dumps(dict(scope, progress=progress)), run_id))

    def page(number, fetched, expected):
        authorize()
        update(dict(page=number, total_fetched=fetched, expected=expected))

    result = _sync_listings(scope['shop_id'], sync_products_async=False, progress=page, expected_scope=scope, actor_id=row['actor_id'])
    update(_totals(result))
    if result.get('error'):
        raise RuntimeError(result['error'])
    print(_totals(result))
