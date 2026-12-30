"""店铺接入、授权检查与生命周期。远程验证期间不持有数据库连接。"""
import re

from pymysql.err import IntegrityError

from core.database import transaction
from core.validation import DomainError, positive_id
from integrations.amazon.sp_api import AmazonSpApiClient
from services.incident_center.business import sync_result
from services.permissions.shop_scope import current, resolve
from services.permissions.authority import active_codes
from . import repository as repo, markets, vault
from .credentials import AuthorizationError, client_parameters, network_options, route_url


def list_shops():
    with transaction() as cur:
        return repo.active_options(cur)


def overview(include_groups, manage_apps=False):
    admin = current().admin
    manage_apps = manage_apps and admin
    include_groups = include_groups and admin
    with transaction() as cur:
        rows = repo.shop_rows(cur)
        if not manage_apps:
            for row in rows:
                row.pop('proxy_ref',None)
                row.pop('group_route',None)
        if admin:
            cur.execute("""SELECT rs.shop_id,r.name FROM role_shops rs JOIN roles r ON r.id=rs.role_id
                        WHERE r.purpose='shop' AND r.status=1 ORDER BY r.id""")
            names = {}
            for item in cur.fetchall():
                names.setdefault(item['shop_id'],[]).append(item['name'])
            for row in rows:
                row['shop_roles'] = names.get(row['id'],[])
        groups = repo.group_options(cur) if include_groups else []
    return dict(data=rows, setup=dict(admin=admin, groups=groups, markets=markets.options(),
                networks=network_options() if manage_apps else []))


def get_shop(shop_id):
    with transaction() as cur:
        rows = repo.shop_rows(cur, shop_id)
    row = _existing(rows[0] if rows else None)
    if not current().admin:
        row.pop('proxy_ref',None)
        row.pop('group_route',None)
    return row


def _existing(row):
    if not row:
        raise DomainError('店铺不存在', 404)
    return row


def _text(value, label, limit):
    if not isinstance(value, str) or not value.strip() or len(value.strip()) > limit:
        raise DomainError(f'{label}不能为空，最多 {limit} 个字符')
    return value.strip()


def _flag(value):
    if str(value) not in ('0', '1', 'True', 'False'):
        raise DomainError('店铺状态或默认标记无效')
    return int(str(value) in ('1', 'True'))


def _require(cur, actor, *permissions):
    if not set(permissions) <= active_codes(cur, actor, lock=True):
        raise DomainError('当前账号无权执行此操作，请刷新后重试', 403)


def _prepare(data, old):
    if not isinstance(data, dict) or not data:
        raise DomainError('请填写店铺资料')
    if data.get('ads_refresh_token') or data.get('ads_profile_id') not in (None, '', old.get('ads_profile_id')):
        raise DomainError('请通过广告授权流程绑定广告账户')
    row = dict(old)
    row['shop_name'] = _text(data.get('shop_name', old.get('shop_name')), '店铺名称', 100)
    row['status'] = _flag(data.get('status', old.get('status', 1)))
    row['is_default'] = _flag(data.get('is_default', old.get('is_default', 0)))
    if old.get('is_default') and not (row['is_default'] and row['status']):
        raise DomainError('请先选择其他店铺作为默认店铺')
    if not row['status'] and (row['is_default'] or old.get('status')):
        raise DomainError('停用店铺请使用单独的停用操作，默认店铺须保持启用')
    group = data.get('credential_group_id')
    if group not in (None, ''):
        row['credential_group_id'] = positive_id(group, '凭证组')
    for key, label, limit in [('seller_id','卖家 ID',50), ('marketplace_id','站点',20)]:
        value = _text(data.get(key, old.get(key)), label, limit)
        row[key] = value if old else value.upper()
    region = markets.REGION_BY_MARKETPLACE.get(row['marketplace_id'])
    row['region'] = _text(data.get('region', old.get('region', region)), '区域', 2).lower()
    if old and any(old[k] != row[k] for k in ('seller_id','marketplace_id','region','credential_group_id')):
        raise DomainError('卖家、站点、区域和应用组关联历史数据，不能在编辑中换绑')
    token = data.get('sp_refresh_token') or data.get('refresh_token')
    if token:
        row['sp_refresh_token'] = _text(token, 'SP-API 刷新令牌', 8192)
        if row['sp_refresh_token'].startswith(vault.PREFIX):
            raise DomainError('请填写亚马逊签发的刷新令牌')
    if 'proxy_ref' in data:
        row['proxy_ref'] = data['proxy_ref'] or None
        if row['proxy_ref']:
            try:
                route_url(row['proxy_ref'])
            except AuthorizationError as exc:
                raise DomainError(str(exc)) from None
    return row


def _group(cur, row, lock=False):
    groups = repo.sp_groups(cur, row.get('credential_group_id'), lock)
    if not groups:
        raise DomainError('未找到启用的应用凭证组，请联系管理员')
    if len(groups) > 1:
        raise DomainError('有多个应用，请选择生成此授权的凭证组')
    return groups[0]


def _record(row, failed, error=None):
    sync_result('shops', 'sp_access', '店铺 SP-API 访问检查未通过', row.get('id', 0), failed,
                market=row['marketplace_id'], scope=(row['seller_id'],row['region'],row['credential_group_id']),
                error=error)


def _probe(row, group):
    if markets.REGION_BY_MARKETPLACE.get(row['marketplace_id']) != row['region']:
        raise DomainError('站点和区域不匹配，请核对站点配置')
    if not re.fullmatch('[A-Za-z0-9]+', row['seller_id']):
        raise DomainError('卖家 ID 只能包含英文字母与数字')
    try:
        args = client_parameters(dict(group, credential_group_id=group['id'], seller_id=row['seller_id'],
                                     marketplace_id=row['marketplace_id'], refresh_token=row.get('sp_refresh_token'),
                                     proxy_ref=row.get('proxy_ref') or group.get('proxy_ref')), 'sp')
    except AuthorizationError as exc:
        raise DomainError(str(exc)) from None
    try:
        client = AmazonSpApiClient(**args, marketplace_id=row['marketplace_id'],
                                   seller_id=row['seller_id'], region=row['region'])
        result = client.get_listings_items(page_size=1)
        if (not isinstance(result, dict) or result.get('errors') or not isinstance(result.get('items'), list)
                or type(result.get('numberOfResults')) is not int or result['numberOfResults'] < 0):
            raise ValueError()
    except Exception as exc:
        status = getattr(getattr(exc, 'response', None), 'status_code', None)
        if row.get('id') or status not in (400, 401, 403):
            _record(row, True, exc)
        if status in (400, 401, 403):
            raise DomainError('无法读取该卖家站点的 Listing，请核对卖家 ID、应用组、刷新令牌及读取权限') from None
        raise DomainError('亚马逊暂时无法完成访问检查，请稍后重试。未更改店铺配置', 424) from None


def save(data, actor, shop_id=None, *, check_only=False):
    with transaction() as cur:
        old = _existing(repo.snapshot(cur, shop_id)) if shop_id is not None else {}
        row = dict(old) if check_only else _prepare(data, old)
        if check_only and not row['status']:
            raise DomainError('已停用的店铺不能检查授权')
        if not old and repo.duplicate(cur, row['seller_id'], row['marketplace_id']):
            raise DomainError('该卖家和站点已存在，请在列表中编辑或重新启用', 409)
        route_changed = old.get('proxy_ref') != row.get('proxy_ref')
        if route_changed and (not current().admin or 'shops:credentials' not in active_codes(cur, actor)):
            raise DomainError('没有配置店铺网络出口的权限', 403)
        replace_token = row.get('sp_refresh_token') != old.get('sp_refresh_token')
        verify = (check_only or not old or replace_token or route_changed
                  or row['status'] > old['status'])
        if verify:
            group = _group(cur, row)
            row['credential_group_id'] = group['id']
    if verify:
        _probe(row, group)
    if replace_token:
        row['sp_refresh_token'] = vault.seal(row['sp_refresh_token'], vault.token_scope(row, 'sp'))
    try:
        with transaction(write=True) as cur:
            permissions = ['shops:edit' if old else 'shops:create']
            set_default = row['is_default'] and not old.get('is_default')
            if set_default:
                permissions.append('shops:set_default')
            if route_changed:
                permissions.append('shops:credentials')
            _require(cur, actor, *permissions)
            rights = resolve(cur,actor)
            if (set_default or route_changed or not old) and not rights.admin:
                raise DomainError('仅管理员可更改全局店铺配置',403)
            if old:
                rights.require(shop_id)
            if old and repo.snapshot(cur, shop_id, lock=True) != old:
                raise DomainError('店铺信息已变化，请刷新后重试', 409)
            if verify and group != _group(cur, row, lock=True):
                raise DomainError('应用配置已更新，请重新检查', 409)
            if not check_only:
                if old:
                    repo.update(cur, row)
                else:
                    shop_id = repo.insert(cur, row)
                if set_default:
                    repo.select_default(cur, shop_id)
                if route_changed:
                    repo.set_route(cur, shop_id, row.get('proxy_ref'), actor)
    except IntegrityError as exc:
        if exc.args[0] == 1062:
            raise DomainError('该卖家和站点已存在，请刷新列表', 409) from None
        raise
    if verify:
        _record(row, False)
    return dict(id=shop_id, sp_checked=verify)


def change_state(shop_id, actor, *, make_default):
    with transaction(write=True) as cur:
        _require(cur, actor, 'shops:set_default' if make_default else 'shops:delete')
        rights = resolve(cur,actor)
        rights.require(shop_id)
        if make_default and not rights.admin:
            raise DomainError('仅管理员可调整默认店铺',403)
        row = _existing(repo.snapshot(cur, shop_id, lock=True))
        if make_default:
            if not row['status']:
                raise DomainError('请先启用店铺')
            repo.select_default(cur, shop_id)
        else:
            if row['is_default']:
                raise DomainError('请先选择其他店铺作为默认店铺')
            repo.disable(cur, shop_id)
