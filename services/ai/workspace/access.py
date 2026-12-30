"""AI工作区显式权限及商品归属；后台同样复核，不依赖菜单可见性。"""
from services.ai import database
from services.permissions.shop_scope import for_actor, current as shop_scope
from services.permissions.catalog import get_user_permission_codes
from core.validation import DomainError


def authorize(actor,permission='ai_chat:use'):
    codes=set(get_user_permission_codes(actor))
    with database.transaction() as cur:
        cur.execute("SELECT id FROM users WHERE id=%s AND status=1 AND account_type='human'",(actor,))
        if not cur.fetchone() or permission not in codes:raise DomainError('缺少权限：'+permission,403)
    return codes


def predicate(actor,codes,alias='l',*,scope=None):
    """只返回固定SQL片段；用户参数始终绑定，不拼入标识符。"""
    shops = (scope or for_actor(actor)).condition(alias + '.shop_id')
    if 'ai_chat:view_all' in codes:return shops,[]
    return f'''{shops} AND EXISTS (SELECT 1 FROM listing_responsibility_scopes rs
        JOIN listing_responsibility_history rh ON rh.scope_id=rs.id
        WHERE rs.shop_id={alias}.shop_id AND BINARY rs.marketplace_id=BINARY {alias}.marketplace_id
        AND BINARY rs.seller_sku=BINARY {alias}.sku AND rh.owner_user_id=%s AND rh.voided_at IS NULL
        AND rh.effective_from_utc<=UTC_TIMESTAMP(3)
        AND (rh.effective_to_utc IS NULL OR rh.effective_to_utc>UTC_TIMESTAMP(3)))''',[actor]


def product(actor,target,permission='ai_chat:use'):
    codes=authorize(actor,permission);where,args=predicate(actor,codes)
    with database.transaction() as cur:
        cur.execute('SELECT l.id FROM amazon_listings l WHERE l.id=%s AND l.is_deleted=0 AND '+where,(target['product_id'],*args))
        if not cur.fetchone():raise DomainError('该商品不在当前AI数据授权范围内',403)
    return codes


def session_visibility():
    """仅用于平台监控元数据。托管按店铺过滤，个人会话所有历史来源都要在授权内。"""
    scope = shop_scope()
    if scope.admin:
        return '1=1'
    return f"""((c.owner_user_id IS NULL AND {scope.condition('c.shop_id')})
        OR (c.owner_user_id IS NOT NULL AND (c.shop_id IS NULL OR {scope.condition('c.shop_id')})
        AND NOT EXISTS (SELECT 1 FROM ai_chat_shops cs WHERE cs.conversation_id=c.id
                        AND NOT ({scope.condition('cs.shop_id')}))
        AND NOT EXISTS (SELECT 1 FROM ai_chat_products cp LEFT JOIN amazon_listings l ON l.id=cp.product_id
                        WHERE cp.conversation_id=c.id AND (l.id IS NULL OR NOT ({scope.condition('l.shop_id')})))
        AND (EXISTS (SELECT 1 FROM ai_chat_products cp WHERE cp.conversation_id=c.id)
          OR EXISTS (SELECT 1 FROM ai_chat_shops cs WHERE cs.conversation_id=c.id)
          OR c.owner_user_id={int(scope.actor)})))"""
