"""档案按字段补缺，人工重生成仅返回预览。模型等待期间不持有连接。"""
import json
import re
from services.permissions.authority import active_codes
from services.permissions.shop_scope import resolve
from services.listings.repository import _get_listing_detail_from_db
from core.database import transaction
from core.validation import DomainError, positive_id
from services.products import bindings
from services.products.suggestions import (
    AI_FIELDS, attributes, variants, variant_name, _extract_model_from_attrs, _extract_material_cn,
    _parse_weight_kg, _parse_dimensions_cm,
)
from services.incident_center import check
from services.listings.declaration import generate_declaration_info


def _generate_model(declare_name_en, dimensions_cm, listing_model=''):
    """仅新产品没有平台型号时，按原申报名首字母和尺寸生成首次型号。"""
    if listing_model:
        return listing_model
    if not declare_name_en:
        return ''
    words = declare_name_en.split()
    initials = ''.join(w[0].upper() for w in words if w)
    if not initials:
        return ''
    if dimensions_cm:
        return f"{initials}-{dimensions_cm}"
    return initials


PRODUCT_FIELDS=('seller_sku','product_name','brand','declare_name_cn','declare_name_en','material_cn','material_en',
                'purpose','model','hs_code','declare_value','currency','asin','fnsku','image_url','image_urls',
                'weight_kg','dimensions_cm','status')


def _create(cur,listing,attrs,item,actor_id):
    sku = listing['sku']
    cur.execute('SELECT 1 FROM product_manual_links WHERE shop_id=%s AND seller_sku=%s',(item['shop_id'],sku))
    if cur.fetchone():
        raise DomainError('此 SKU 曾解除关联，请手动建档或关联已有产品',409)
    images = [i['media_location'] for i in listing.get('images') or []
              if i.get('media_location') and i.get('image_type')!='main']
    brand = listing.get('brand') or ''
    draft = dict(seller_sku=sku,product_name='',status=1,asin=item['asin'],fnsku=listing.get('fn_sku'),
                 currency=listing.get('list_price_currency') or 'USD',brand='无' if brand.lower()=='generic' else brand[:100],
                 image_url=listing.get('main_image_url'),image_urls=json.dumps(images,ensure_ascii=False) if images else None,
                 model=_extract_model_from_attrs(attrs)[:100],weight_kg=_parse_weight_kg(attrs),
                 dimensions_cm=_parse_dimensions_cm(attrs),material_cn=_extract_material_cn(attrs)[:200])
    cur.execute('INSERT INTO products (draft,'+','.join(PRODUCT_FIELDS)+') VALUES (1,'+
                ','.join(['%s']*len(PRODUCT_FIELDS))+')', tuple(draft.get(k) for k in PRODUCT_FIELDS))
    pid = cur.lastrowid
    bindings.add(cur,pid,item,primary=True)
    bindings.log(cur,pid,'sync',{'sku':sku,'shop_id':item['shop_id']},actor_id=actor_id)
    return pid


def _source(cur,listing,actor_id,preview):
    scope = resolve(cur,actor_id) if actor_id else bindings.actor(cur)
    if scope.actor:
        required = {'amazon_listings:sync'}
        if preview:
            required.update(('amazon_listings:page','products:edit','products:page'))
        if not required <= active_codes(cur,scope.actor):
            raise DomainError('资料生成权限已变化，请刷新',403)
    item = bindings.source(cur,listing['shop_id'],listing['sku'],listing['id'],scope=scope)
    if (any(item[k]!=listing[k] for k in ('seller_id','marketplace_id','asin'))
            or item['listing_updated_at']!=listing.get('updated_at')):
        raise DomainError('Listing 资料已变更，请重新核对',409)
    return item,scope


def _locked(cur,listing,pid,scope):
    cur.execute(f"""SELECT p.*,p.ai_fill_until>UTC_TIMESTAMP(6) AS busy
        FROM products p WHERE p.id=%s AND p.status=1 AND {bindings.complete_scope(scope)}
        AND EXISTS (SELECT 1 FROM product_sales v WHERE v.id=p.id AND v.shop_id=%s
                    AND v.listing_id=%s AND BINARY v.seller_sku=BINARY %s) FOR UPDATE""",
        (pid,listing['shop_id'],listing['id'],listing['sku']))
    row=cur.fetchone()
    if not row:
        raise DomainError('档案不可维护，请核对全部关联店铺、启用状态及销售身份',409)
    return row


def _reserve(listing, *, actor_id=None, preview=None):
    with transaction(write=True,read_committed=True) as cur:
        item,scope=_source(cur,listing,actor_id,preview)
        cur.execute("""SELECT product_id FROM product_listing_bindings
            WHERE shop_id=%s AND seller_sku=%s""",(listing['shop_id'],listing['sku']))
        link=cur.fetchone()
        if preview and (not link or link['product_id']!=preview['id']):
            raise DomainError('销售关联已变化，请重新打开档案',409)
        pid=link['product_id'] if link else _create(cur,listing,attributes(listing),item,actor_id)
        row=_locked(cur,listing,pid,scope)
        if preview and row['revision']!=preview['revision']:
            raise DomainError('产品资料已变化，请重新打开档案',409)
        fields=preview['fields'] if preview else [k for k in AI_FIELDS if not (row[k] or '').strip()]
        if fields:
            if row['busy']:
                raise DomainError('该档案正在生成资料，请稍后查看',409)
            # 到期后允许接管；旧请求只可清理自己持有的占用，不能写回过时结果。
            cur.execute("""UPDATE products SET ai_fill_until=UTC_TIMESTAMP(6)+INTERVAL 10 MINUTE,
                        updated_at=updated_at WHERE id=%s""",(pid,))
            cur.execute('SELECT ai_fill_until FROM products WHERE id=%s',(pid,))
            row['ai_fill_until']=cur.fetchone()['ai_fill_until']
        return row,fields,not link


def _generate(listing,row,fields):
    attrs=attributes(listing)
    parts=variants(listing,attrs)
    if listing.get('parent_sku') and not parts:
        parts=[listing['sku']]
    source={k:listing.get(k) for k in ('item_name','brand','variation_theme','product_type','title_differentiation')}
    source.update(variant=parts,bullets=[b.get('content') for b in listing.get('bullets') or []],
                  dimensions_cm=row['dimensions_cm'],model=row['model'],
                  existing={v:row[k] for k,v in AI_FIELDS.items() if k not in fields and row[k]},
                  attributes={k:attrs[k] for k in ('material','color','ink','size','style','pattern','number_of_items',
                              'item_package_quantity','model_number') if k in attrs})
    decl=generate_declaration_info(listing.get('product_description') or '',
        '' if 'material_cn' in fields else row['material_cn'],source,[AI_FIELDS[k] for k in fields])
    values={}
    for key in fields:
        raw=decl.get(AI_FIELDS[key])
        value=raw.strip() if isinstance(raw,str) else ''
        if not value or len(value)>200 or any(ord(c)<32 for c in value):
            continue
        if key=='hs_code' and not re.fullmatch('[0-9]{10}',value):
            continue
        if key=='declare_name_en' and len(value)>35:
            continue
        values[key]=variant_name(value,parts) if key=='product_name' else value
    return values


def _complete(listing,row,values,*,actor_id=None,preview=False,created=False):
    pid=row['id']
    with transaction(write=True,read_committed=True) as cur:
        _,scope=_source(cur,listing,actor_id,preview)
        latest=_locked(cur,listing,pid,scope)
        if (latest['revision']!=row['revision'] or not latest['busy']
                or latest['ai_fill_until']!=row['ai_fill_until']):
            raise DomainError('生成期间资料已变化或已超时，未覆盖任何内容，请刷新核对',409)
        if preview or not values:
            return
        updates={k:v for k,v in values.items() if k in AI_FIELDS and not (latest[k] or '').strip()}
        if created and not latest['model'] and updates.get('declare_name_en'):
            updates['model']=_generate_model(updates['declare_name_en'],latest['dimensions_cm'])[:100]
        if updates:
            cur.execute('UPDATE products SET '+','.join(k+'=%s' for k in updates)+',revision=revision+1 WHERE id=%s',
                        (*updates.values(),pid))
            bindings.log(cur,pid,'initial' if created else 'ai_fill',updates,actor_id=actor_id)


def _run(listing, *, actor_id=None, preview=None):
    row,fields,created=_reserve(listing,actor_id=actor_id,preview=preview)
    values={}
    if fields:
        try:
            values=_generate(listing,row,fields)
            _complete(listing,row,values,actor_id=actor_id,preview=bool(preview),created=created)
        finally:
            with transaction(write=True,read_committed=True) as cur:
                cur.execute("""UPDATE products SET ai_fill_until=NULL,updated_at=updated_at
                            WHERE id=%s AND ai_fill_until=%s""",(row['id'],row['ai_fill_until']))
        missing=[k for k in fields if k not in values]
        findings=[dict(code='declaration_draft',title='产品 AI 资料未完整生成，请核对',
                       sku=listing['sku'],ref=listing['sku'],qty=len(missing))] if missing else []
        check('listing',('preview' if preview else 'fill',listing['sku'],sorted(fields) if preview else None),
              findings,shop_id=listing['shop_id'],market=listing['marketplace_id'],scope=listing['seller_id'])
    return row['id'],created,values,[k for k in fields if k not in values]


def sync_from_listing(sku,listing,*,actor_id=None):
    if not listing or listing['sku']!=sku:
        raise DomainError('未找到有效 Listing',404)
    pid,created,values,missing=_run(listing,actor_id=actor_id)
    message=f'已补全 {len(values)} 项资料' if values else '已有资料完整，未调用 AI'
    if missing:
        message=f'已补全 {len(values)} 项，另有 {len(missing)} 项待补充，请核对'
    if created:
        message='已建草稿，请在产品档案核对单件申报货值。'+message
    return {'status':'success','message':message,
            'data':{'id':pid,'action':'created' if created else 'updated','filled':list(values),'missing':missing}}


def preview_fields(pid,data):
    fields=data.get('fields')
    if not isinstance(fields,list) or not fields or len(fields)>len(AI_FIELDS) or any(
            not isinstance(k,str) or k not in AI_FIELDS for k in fields):
        raise DomainError('请选择需要生成的资料')
    revision=positive_id(data.get('revision'),'资料版本')
    bid=positive_id(data.get('binding_id'),'销售关联')
    with transaction() as cur:
        scope=bindings.actor(cur)
        cur.execute(f"""SELECT v.shop_id,v.seller_sku,v.listing_id FROM product_sales v
            JOIN products p ON v.id=p.id WHERE v.id=%s AND v.binding_id=%s
            AND {scope.condition('v.shop_id')} AND {bindings.complete_scope(scope)}""",(pid,bid))
        link=cur.fetchone()
        if not link or not link['listing_id']:
            raise DomainError('无可用的关联 Listing 或没有维护权限',403)
    listing=_get_listing_detail_from_db(link['shop_id'],link['seller_sku'],product_only=True)
    if not listing or listing['id']!=link['listing_id']:
        raise DomainError('关联 Listing 已变化，请重新打开档案',409)
    preview=dict(id=pid,revision=revision,fields=list(dict.fromkeys(fields)))
    _,_,values,missing=_run(listing,preview=preview)
    return {'status':'success','data':{'values':values,'missing':missing}}
