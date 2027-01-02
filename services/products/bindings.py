"""销售身份只按当前店铺、卖家、站点及精确 SKU 确认，禁止全局 SKU 回退。"""
import json
from urllib.parse import urlsplit
from services.shops.markets import sales_url
from core.validation import DomainError, positive_id
from services.permissions.shop_scope import current, resolve


def actor(cur):
    scope = current()
    return resolve(cur, scope.actor) if scope.actor else scope


def log(cur, pid, action, changes, *, actor_id=None):
    cur.execute("""INSERT INTO product_changes(product_id,actor_id,action,changes,created_at)
                   VALUES (%s,%s,%s,%s,UTC_TIMESTAMP())""",
                (pid, actor_id or current().actor or None, action, json.dumps(changes, ensure_ascii=False, default=str)))


def visible(scope):
    if scope.admin:
        return '1=1'
    return f"EXISTS (SELECT 1 FROM product_sales v WHERE v.id=p.id AND {scope.condition('v.shop_id')})"


def complete_scope(scope):
    if scope.admin:
        return '1=1'
    # 局部授权只能读公共资料，不能修改共享档案或读取其他店铺的历史。
    return f"""NOT EXISTS (SELECT 1 FROM product_listing_bindings b
        LEFT JOIN product_sales x ON x.binding_id=b.id
        WHERE b.product_id=p.id AND (x.id IS NULL OR NOT ({scope.condition('b.shop_id')})))"""


def lock(cur, pid, revision):
    cur.execute("SELECT * FROM products WHERE id=%s FOR UPDATE", (pid,))
    row = cur.fetchone()
    scope = actor(cur)
    cur.execute(f"SELECT 1 FROM products p WHERE id=%s AND {visible(scope)} AND {complete_scope(scope)}", (pid,))
    if not row or not cur.fetchone():
        raise DomainError("档案不存在或不在可维护范围内", 403)
    if positive_id(revision, '资料版本') != row['revision']:
        raise DomainError("资料已变更，请刷新后重新核对", 409)
    return row, scope


def source(cur, shop, sku, listing_id=None, *, scope=None):
    scope = scope or actor(cur)
    scope.require(shop)
    cur.execute("""SELECT id shop_id,marketplace_id,seller_id FROM amazon_shops
                   WHERE id=%s AND status=1 FOR UPDATE""", (shop,))
    account = cur.fetchone()
    if not account or not account['seller_id'] or not account['marketplace_id']:
        raise DomainError("店铺未启用或授权资料不完整")
    cur.execute("""SELECT id,sku,asin,seller_id,parentage_level,is_deleted,updated_at FROM amazon_listings
        WHERE shop_id=%s AND marketplace_id=%s AND sku=%s FOR UPDATE""",
        (shop, account['marketplace_id'], sku))
    row = cur.fetchone()
    if listing_id and (not row or row['id'] != listing_id):
        raise DomainError("Listing 已变化，请刷新后再操作", 409)
    if row and (row['sku'] != sku or row['is_deleted'] or row['seller_id'] != account['seller_id']
                or (row['parentage_level'] or '').strip().lower() in ('parent','variation_parent')):
        raise DomainError("仅可关联本店铺有效的非父体 Listing", 409)
    return {**account, 'sku':sku, 'asin':row['asin'] if row else None,
            'listing_updated_at':row['updated_at'] if row else None}


def add(cur, pid, item, *, primary=False):
    cur.execute("""SELECT id FROM product_listing_bindings WHERE shop_id=%s
        AND seller_sku=%s FOR UPDATE""", (item['shop_id'],item['sku']))
    if cur.fetchone():
        raise DomainError("此销售 SKU 已有档案，请核对原关联", 409)
    url = sales_url(item['marketplace_id'],item['asin'])
    cur.execute("""INSERT INTO product_listing_bindings
        (product_id,is_primary,shop_id,seller_id,marketplace_id,seller_sku,asin,sales_url)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
        (pid,int(primary),item['shop_id'],item['seller_id'],item['marketplace_id'],item['sku'],item['asin'],url))
    return cur.lastrowid


def change(cur, pid, data):
    row, scope = lock(cur, pid, data.get('revision'))
    if not row['status']:
        raise DomainError("请先恢复档案")
    if data.get('action') == 'metadata':
        bid = positive_id(data.get('binding_id'),'销售关联')
        cur.execute("""SELECT shop_id,seller_sku sku,sales_url,amazon_internal_id
                       FROM product_listing_bindings WHERE product_id=%s AND id=%s FOR UPDATE""",(pid,bid))
        item = cur.fetchone()
        if not item:
            raise DomainError('销售关联已变化',409)
        scope.require(item['shop_id'])
        fields = {}
        for key,limit in [('sales_url',500),('amazon_internal_id',50)]:
            value = data.get(key,item[key])
            if value is not None and (not isinstance(value,str) or len(value)>limit):
                raise DomainError('请核对销售资料长度')
            fields[key] = (value or '').strip() or None
        if fields['sales_url']:
            try:
                url = urlsplit(fields['sales_url'])
                if url.scheme not in ('https','http') or not url.hostname or url.username or url.password:
                    raise ValueError
            except ValueError:
                raise DomainError('请填写有效的销售链接') from None
        changes = {k:[item[k],v] for k,v in fields.items() if item[k]!=v}
        if not changes:
            return
        cur.execute("UPDATE product_listing_bindings SET sales_url=%s,amazon_internal_id=%s WHERE id=%s",
                    (fields['sales_url'],fields['amazon_internal_id'],bid))
        item.update(changes)
    elif data.get('action') == 'link':
        shop = positive_id(data.get('shop_id'), '店铺')
        item = source(cur, shop, str(data.get('sku') or ''), positive_id(data.get('listing_id'), 'Listing'))
        if item['asin'] != data.get('asin'):
            raise DomainError("Listing 已变化，请刷新后再操作", 409)
        add(cur, pid, item)
    elif data.get('action') in ('unlink','release'):
        release = data['action']=='release'
        if release:
            cur.execute("SELECT 1 FROM product_changes WHERE product_id=%s AND action NOT IN ('sync','initial','ai_fill') LIMIT 1",(pid,))
            if not row['draft'] or cur.fetchone():
                raise DomainError("仅可释放未经修改的自动草稿",409)
        bid = positive_id(data.get('binding_id'), '关联')
        cur.execute("""SELECT b.shop_id,b.seller_sku sku,b.is_primary,b.purchase_cost,
                EXISTS(SELECT 1 FROM purchase_order_items t WHERE t.binding_id=b.id) used
                FROM product_listing_bindings b WHERE b.id=%s AND b.product_id=%s FOR UPDATE""", (bid,pid))
        item = cur.fetchone()
        if not item or bool(item['is_primary'])!=release or item['used'] or item['purchase_cost'] is not None:
            raise DomainError("初始身份或已有采购、成本的关联不可解除", 409)
        scope.require(item['shop_id'])
        if release:
            cur.execute("UPDATE products SET status=0 WHERE id=%s", (pid,))
        cur.execute("""INSERT INTO product_manual_links(shop_id,seller_sku,product_id) VALUES (%s,%s,%s)
                       ON DUPLICATE KEY UPDATE product_id=VALUES(product_id)""",(item['shop_id'],item['sku'],pid))
        cur.execute("DELETE FROM product_listing_bindings WHERE id=%s", (bid,))
    else:
        raise DomainError("请选择关联或解除关联")
    cur.execute("UPDATE products SET revision=revision+1 WHERE id=%s", (pid,))
    audit = {'shop_id':item['shop_id'], 'sku':item['sku']}
    if data['action']=='metadata':
        audit.update(changes)
    log(cur,pid,data['action'],audit)
