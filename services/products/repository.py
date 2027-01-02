"""档案查询按产品分页，当前页批量装配授权销售身份。"""
import json
from datetime import datetime, timezone
from core.validation import DomainError, positive_id
from services.permissions.shop_scope import current, directory
from .suggestions import attributes, differences, variants, value_estimate
from .bindings import visible, complete_scope

REQUIRED = {
    'product_name':'中文名','declare_name_cn':'中文申报名','declare_name_en':'英文申报名',
    'declare_value':'申报货值','currency':'币种','hs_code':'HS 编码',
    'weight_kg':'重量','dimensions_cm':'尺寸','material_cn':'中文材质','material_en':'英文材质','purpose':'用途',
}
CHECKS = {key: (f"IFNULL(p.{key},0)<=0" if key in ('declare_value','weight_kg')
                else f"TRIM(IFNULL(p.{key},''))=''") for key in REQUIRED}
INCOMPLETE = '('+' OR '.join([*CHECKS.values(), 'p.draft=1'])+')'
PUBLIC = """p.id,p.product_name,p.declare_name_cn,p.declare_name_en,p.declare_value,p.currency,
            p.material_cn,p.material_en,p.purpose,p.weight_kg,p.dimensions_cm,p.hs_code,p.draft,p.status,p.revision,p.updated_at"""
DETAIL = """p.brand,p.model,p.is_electric,p.is_magnetic,
            p.remark,p.image_urls"""


def _rows(cur, where, args, limit, offset, *, detail=False):
    scope = current()
    extra = ','+DETAIL if detail else ''
    cur.execute(f"""SELECT {PUBLIC},p.image_url,p.seller_sku,{complete_scope(scope)} editable {extra}
        FROM products p WHERE {where} ORDER BY p.id DESC LIMIT %s OFFSET %s""", (*args,limit,offset))
    rows = list(cur.fetchall())
    if not rows:
        return []
    by_id = {r['id']:r for r in rows}
    for r in rows:
        r['bindings'] = []
        r['updated_at'] = str(r['updated_at'] or '')
        if detail:
            r['has_saved_image'] = bool(r['image_url'])
        if not r['editable']:
            r['image_url'] = r['seller_sku'] = None
            if detail:
                raise DomainError('共享档案仅可查看授权范围内的摘要',403)
        r['missing'] = [label for k,label in REQUIRED.items() if not str(r[k] or '').strip()
                        or (k in ('weight_kg','declare_value') and r[k]<=0)]
        if not detail:
            for field in ('material_cn','material_en','purpose'):
                r.pop(field,None)
        if r['draft']:
            r['missing'].append('人工确认')
    # 列表仅提取变体字段，详情才读取完整属性。
    extra = ",v.amazon_internal_id,v.sales_url,l.attributes_json,l.brand" if detail else """,
        IF(JSON_VALID(l.attributes_json),JSON_OBJECT(
          'ink',JSON_EXTRACT(l.attributes_json,'$.ink'),'color',JSON_EXTRACT(l.attributes_json,'$.color'),'size',JSON_EXTRACT(l.attributes_json,'$.size'),
          'style',JSON_EXTRACT(l.attributes_json,'$.style'),'pattern',JSON_EXTRACT(l.attributes_json,'$.pattern'),
          'number_of_items',JSON_EXTRACT(l.attributes_json,'$.number_of_items'),
          'item_package_quantity',JSON_EXTRACT(l.attributes_json,'$.item_package_quantity')),NULL) attributes_json"""
    cur.execute(f"""SELECT v.id,v.binding_id,v.shop_id,v.marketplace_id,v.seller_sku sku,v.listing_id,
               v.asin,v.fnsku,v.is_primary,s.shop_name,l.is_deleted,l.main_image_url,l.parent_sku,l.variation_theme {extra}
        FROM product_sales v JOIN amazon_shops s ON s.id=v.shop_id LEFT JOIN amazon_listings l ON l.id=v.listing_id
        WHERE v.id IN %s AND {scope.condition('v.shop_id')} ORDER BY v.is_primary DESC,v.binding_id""",
        (tuple(by_id),))
    for link in cur.fetchall():
        row = by_id[link.pop('id')]
        row['image_url'] = row['image_url'] or link.get('main_image_url')
        link.pop('main_image_url',None)
        if detail:
            link['differences'] = differences(row,link)
        link['variant'] = ' · '.join(variants(link,attributes(link)))
        for key in ('attributes_json','brand','parent_sku','variation_theme'):
            link.pop(key,None)
        row['bindings'].append(link)
    return rows


def _attach_estimates(cur, rows):
    """只查当前页缺少货值的有效关联，报价不写入产品或销售视图。"""
    targets = {}
    for row in rows:
        if row.get('declare_value') or not row.get('status', 1) or not row.get('editable', True):
            continue
        for link in row.get('bindings', [row]):
            if link.get('listing_id') and not link.get('is_deleted'):
                targets[link['listing_id']] = link
    if not targets:
        return
    scope = current()
    cur.execute(f"""SELECT l.id,l.shop_id,l.sku,l.asin,l.marketplace_id,
            IF(JSON_VALID(l.attributes_json),JSON_OBJECT('purchasable_offer',
                JSON_EXTRACT(l.attributes_json,'$.purchasable_offer')),NULL) attributes_json
        FROM amazon_listings l JOIN amazon_shops s ON s.id=l.shop_id AND s.status=1
           AND BINARY s.seller_id=BINARY l.seller_id AND BINARY s.marketplace_id=BINARY l.marketplace_id
        WHERE l.id IN %s AND {scope.condition('l.shop_id')} AND l.is_deleted=0
          AND LOWER(TRIM(IFNULL(l.parentage_level,''))) NOT IN ('parent','variation_parent')""",
        (tuple(targets),))
    at = datetime.now(timezone.utc)
    for listing in cur.fetchall():
        link = targets[listing['id']]
        if any(listing[k] != link[k] for k in ('shop_id','sku','asin','marketplace_id')):
            continue
        estimate = value_estimate(listing, at)
        if estimate:
            link['value_estimate'] = estimate


def detail(cur, pid, *, can_listings=False):
    rows = _rows(cur, f'p.id=%s AND {visible(current())}', (pid,), 1, 0, detail=True)
    if not rows:
        raise DomainError('档案不存在或无权查看',404)
    row = rows[0]
    if can_listings:
        _attach_estimates(cur, rows)
    if row['draft']:
        cur.execute("""SELECT 1 FROM product_changes WHERE product_id=%s AND action NOT IN ('sync','initial','ai_fill') LIMIT 1""",(pid,))
        row['releasable'] = not cur.fetchone()
    return row


def history(cur, pid, page):
    detail(cur,pid)
    cur.execute("""SELECT h.action,h.changes,h.created_at,h.actor_id,COALESCE(u.nickname,u.username) actor
                   FROM product_changes h LEFT JOIN users u ON u.id=h.actor_id
                   WHERE h.product_id=%s ORDER BY h.id DESC LIMIT 21 OFFSET %s""",(pid,(page-1)*20))
    rows = list(cur.fetchall())
    for r in rows:
        r['created_at'] = str(r['created_at'])
        r['changes'] = json.loads(r['changes'])
        if 'shop_id' in r['changes'] and not current().allows(r['changes']['shop_id']):
            r['changes'] = {}
    return {'list':rows[:20], 'more':len(rows)>20}


def _pending(cur, scope, keyword, offset, limit):
    sql = f""" FROM amazon_listings l JOIN amazon_shops s ON s.id=l.shop_id AND s.status=1
        AND BINARY s.marketplace_id=BINARY l.marketplace_id AND BINARY s.seller_id=BINARY l.seller_id
        LEFT JOIN product_listing_bindings b ON b.shop_id=l.shop_id AND b.seller_sku=l.sku COLLATE utf8mb4_bin
        LEFT JOIN product_manual_links manual ON manual.shop_id=l.shop_id AND manual.seller_sku=l.sku COLLATE utf8mb4_bin
        WHERE {scope.condition('l.shop_id')} AND l.is_deleted=0 AND b.id IS NULL
        AND LOWER(TRIM(IFNULL(l.parentage_level,''))) NOT IN ('parent','variation_parent')"""
    args = []
    if keyword:
        sql += ' AND (l.sku LIKE %s OR l.asin LIKE %s OR l.item_name LIKE %s OR s.shop_name LIKE %s)'
        args = [keyword]*4
    cur.execute('SELECT COUNT(*) n'+sql,args)
    total = cur.fetchone()['n']
    if not limit:
        return total, []
    cur.execute("""SELECT l.id listing_id,l.shop_id,l.marketplace_id,s.shop_name,l.sku,l.asin,
                l.main_image_url image_url,l.item_name,manual.product_id IS NOT NULL manual_only"""+sql+" ORDER BY l.id DESC LIMIT %s OFFSET %s",
                (*args,limit,offset))
    return total,cur.fetchall()


def search(cur, query, *, can_listings):
    scope = current()
    page = positive_id(query.get('page',1),'页码')
    size = min(100,positive_id(query.get('page_size',20),'每页条数'))
    if page>1000000:
        raise DomainError('页码超出范围')
    offset = (page-1)*size
    tab = query.get('tab','active')
    filters = {'active':'p.status=1','missing':'p.status=1 AND '+INCOMPLETE,'archived':'p.status=0','pending':'0'}
    if tab not in filters or (tab=='pending' and not can_listings):
        raise DomainError('不可用的筛选范围',403)
    text = str(query.get('keyword','')).strip()[:200]
    keyword = '%'+text+'%' if text else None
    where = visible(scope)
    args = []
    if keyword:
        where += f""" AND (p.product_name LIKE %s OR p.declare_name_cn LIKE %s OR p.declare_name_en LIKE %s
            OR p.hs_code LIKE %s OR EXISTS(SELECT 1 FROM product_sales v JOIN amazon_shops s ON s.id=v.shop_id
            WHERE v.id=p.id AND {scope.condition('v.shop_id')} AND
            (v.seller_sku LIKE %s OR v.asin LIKE %s OR v.fnsku LIKE %s OR s.shop_name LIKE %s)))"""
        args = [keyword]*8
    cur.execute(f"""SELECT COUNT(IF(status=1,1,NULL)) active,COUNT(IF(status=0,1,NULL)) archived,
                COUNT(IF(status=1 AND {INCOMPLETE},1,NULL)) missing FROM products p WHERE {where}""",args)
    counts = cur.fetchone()
    if can_listings:
        counts['pending'], pending = _pending(cur,scope,keyword,offset,size if tab=='pending' else 0)
    rows = pending if tab=='pending' else _rows(cur,where+' AND '+filters[tab],args,size,offset)
    if can_listings:
        _attach_estimates(cur, rows)
    return {'list':rows,'page':page,'page_size':size,'total':counts[tab],'counts':counts,
            'shops':[s for s in directory(cur,scope) if s['status']==1]}
