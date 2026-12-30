"""企业自用应用配置。密钥只写，已绑定应用的变动必须先用候选配置复核。"""
import re
import uuid

from core.database import transaction
from core.validation import DomainError
from services.permissions.shop_scope import resolve
from services.advertising import profiles
from services.incident_center.business import sync_result
from . import management, repository as repo, vault
from .credentials import AuthorizationError, callback_url, client_parameters, route_url


def listing():
    with transaction() as cur:
        rows = repo.applications(cur)
        shops = repo.bound_shops(cur)
    groups = {}
    for shop in shops:
        groups.setdefault(shop['credential_group_id'], []).append(shop)
    result = []
    for row in rows:
        public = {k:row[k] for k in ('id','group_name','status','version','updated_at','proxy_ref','sp_mode','ads_mode')}
        public['shops'] = groups.get(row['id'], [])
        public['legacy_proxy'] = bool(row['proxy_url'])
        for api in ('sp', 'ads'):
            client = (row[api+'_client_id'] or '').strip()
            public[api+'_hint'] = '••••' + client[-5:] if len(client)>8 else ('已设置' if client else '')
            public[api+'_ready'] = bool(client and (row[api+'_client_secret'] or '').strip())
        result.append(public)
    return dict(groups=result, callback=callback_url())


def _snapshot(cur, group_id, lock=False):
    if not group_id:
        return {}, []
    rows = repo.applications(cur, group_id, lock)
    if not rows:
        raise DomainError('应用不存在', 404)
    return rows[0], repo.bound_shops(cur, group_id, lock)


def _candidate(body, old, shops):
    if not isinstance(body, dict):
        raise DomainError('请填写应用资料')
    if old and body.get('version') != old['version']:
        raise DomainError('应用已更新，请刷新后重试',409)
    group = dict(old, group_name=management._text(body.get('group_name'), '应用名称',50),
                 status=management._flag(body.get('status',old.get('status',1))))
    if not group['status'] and any(s['status'] for s in shops):
        raise DomainError('有启用的店铺依赖此应用，不能停用')
    route = body.get('proxy_ref', old.get('proxy_ref')) or None
    if route:
        try:
            route_url(route)
        except AuthorizationError as exc:
            raise DomainError(str(exc)) from None
    group['proxy_ref'] = route
    if any(k in body for k in ('proxy_url','company','company_id','group_code')):
        raise DomainError('仅可选用当前企业预设的出口')
    changed = set()
    for api,mode in [('sp','private'),('ads','direct')]:
        if body.get(api+'_mode',mode) != mode or old.get(api+'_mode',mode) != mode:
            raise DomainError('当前版本只支持私有卖家应用和直接广告主')
        key,secret = api+'_client_id',api+'_client_secret'
        group[key] = old.get(key)
        group[secret] = old.get(secret)
        if body.get(key):
            client = management._text(body[key], 'Client ID', 255)
            if not re.fullmatch(r'[A-Za-z0-9._:-]+',client):
                raise DomainError('Client ID 格式不正确')
            if client != old.get(key):
                if old.get(key) and any(s[api+'_refresh_token'] for s in shops):
                    raise DomainError('已有授权的应用不能更换 Client ID')
                if not body.get(secret):
                    raise DomainError('更换 Client ID 时须同时填写对应密钥')
            group[key] = client
        if body.get(secret):
            value = management._text(body[secret], 'Client Secret', 2048)
            if not group[key] or value.startswith(vault.PREFIX):
                raise DomainError('请同时核对 Client ID 与原始密钥')
            group[secret] = value
            changed.add(api)
        if not old and bool(group[key]) != bool(group[secret]):
            raise DomainError('应用 ID 和密钥需要成对填写')
    if not old and not group['sp_client_id']:
        raise DomainError('请先配置 SP-API 应用')
    return group, changed


def _verify(group, shops, changed):
    # 保存前只读验证；不占写事务，也不修改原店铺的授权。
    for shop in shops:
        for api in changed:
            if not shop[api+'_refresh_token']:
                continue
            try:
                candidate = dict(shop,client_id=group[api+'_client_id'], client_secret=group[api+'_client_secret'],
                                 proxy_url=group['proxy_url'],proxy_ref=shop['proxy_ref'] or group['proxy_ref'])
                if api == 'sp':
                    management._probe(shop, candidate)
                else:
                    creds = client_parameters(candidate,'ads',oauth=True)
                    token = vault.reveal(shop['ads_refresh_token'],vault.token_scope(shop,'ads'))
                    matches = profiles._fetch(shop,creds,token)
                    if not matches or (shop['ads_profile_id'] and shop['ads_profile_id'] not in matches):
                        raise ValueError()
            except Exception as exc:
                if api == 'ads':
                    _verification(shop,True,exc)
                raise DomainError(f"店铺 #{shop['id']} 的 {api.upper()} 检查未通过，已保留原配置",424) from None


def _verification(shop,failed,error=None):
    sync_result('shops','ads_app_change','广告应用配置变更验证失败',shop['id'],failed,
                market=shop['marketplace_id'],scope=(shop['seller_id'],shop['region'],shop['credential_group_id']),
                error=error)


def save(body, actor, group_id=None):
    if group_id == 0:
        raise DomainError('应用编号无效')
    with transaction() as cur:
        if not resolve(cur,actor).admin:
            raise DomainError('仅管理员可维护开发者应用',403)
        old, shops = _snapshot(cur,group_id)
    group, changed = _candidate(body,old,shops)
    verify = set(changed)
    if group['proxy_ref'] != old.get('proxy_ref') or (group['status'] and not old.get('status')):
        verify.update(('sp','ads'))
    _verify(group,shops,verify)
    with transaction(write=True) as cur:
        management._require(cur,actor,'shops:page','shops:credentials')
        if not resolve(cur,actor).admin:
            raise DomainError('管理员权限已变化',403)
        if (old,shops) != _snapshot(cur,group_id,True):
            raise DomainError('应用或关联店铺已更新，请刷新后重试', 409)
        if not group_id:
            group_id = repo.new_group(cur,group['group_name'],'app_'+uuid.uuid4().hex)
        for api in changed:
            k = api+'_client_secret'
            group[k] = vault.seal(group[k],vault.app_scope(group_id,api))
        repo.write_group(cur,dict(group,id=group_id,actor=actor))
    for s in shops:
        if 'sp' in verify and s['sp_refresh_token']:
            management._record(s,False)
        if 'ads' in verify and s['ads_refresh_token']:
            _verification(s,False)
    return dict(id=group_id)
