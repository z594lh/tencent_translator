"""复核会话与托管商品的当前账户范围。"""
from services.permissions.shop_scope import current as shop_scope
from services.ai import database
from core.validation import DomainError, positive_id


def managed_identity(managed_id):
    """只取当前账户范围，无凭据密钥；后续会话编号必须再核对此边界。"""
    with database.transaction() as cur:
        cur.execute('''SELECT m.*,s.credential_group_id,s.region,s.ads_profile_id,s.shop_name,s.status shop_status,s.marketplace_id account_marketplace
            FROM ai_operation_managed_asins m JOIN amazon_shops s ON s.id=m.shop_id WHERE m.id=%s''',
            (positive_id(managed_id,'托管编号'),))
        managed=cur.fetchone()
    if not managed:raise DomainError('托管ASIN不存在',404)
    shop_scope().require(managed['shop_id'])
    if managed['account_marketplace']!=managed['marketplace_id']:raise DomainError('店铺站点已变化，请先核对托管范围',409)
    identity={key:managed[key] for key in ('credential_group_id','region','marketplace_id','ads_profile_id','asin')}
    identity['id']=managed['shop_id']
    return managed,identity


def require_session(session_id):
    """会话按账户范围核验，不要求存在托管配置。"""
    from services.ai.workspace import products
    with database.transaction() as cur:
        cur.execute('SELECT * FROM ai_conversations WHERE id=%s',(positive_id(session_id,'会话'),));session=cur.fetchone()
    if not session:raise DomainError('会话不存在',404)
    if session.get('owner_user_id'):
        return session,{'id':None,'current_conversation_id':session['id']}
    target=products.resolve(session['shop_id'],session['asin'])
    if session['scope_key']!=target['scope_key']:raise DomainError('会话账户配置已变化，不允许跨账户读取',409)
    return session,target
