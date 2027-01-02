"""产品维护，资料和审计同事务提交。销售身份及采购成本不能通过编辑档案改写。"""
import json
import re
from decimal import Decimal, InvalidOperation
from core.database import transaction
from core.validation import DomainError, positive_id
from . import bindings
from .media import _save_product_image

TEXT = {'product_name':200,'declare_name_cn':200,'declare_name_en':200,'material_cn':200,
        'material_en':200,'purpose':200,'brand':100,'model':100,'hs_code':20,
        'remark':10000,'dimensions_cm':100,'currency':3}


def _values(data):
    result = {}
    for field, limit in TEXT.items():
        if field not in data:
            continue
        value = data[field] or ''
        if not isinstance(value,str) or len(value.strip())>limit:
            raise DomainError(f'请核对资料格式，单项不能超过 {limit} 个字符')
        result[field] = value.strip() or None
    for k in ('is_electric','is_magnetic'):
        if k in data:
            if str(data[k]) not in ('0','1'):
                raise DomainError('请确认带电及带磁选项')
            result[k] = int(data[k])
    for k,scale,limit in (('weight_kg',3,100000),('declare_value',2,100000000)):
        if k not in data:
            continue
        if data[k] in ('',None):
            result[k] = None
            continue
        try:
            value = Decimal(str(data[k]))
        except InvalidOperation:
            raise DomainError('请核对重量及货值') from None
        if not value.is_finite() or not 0<value<limit or value!=round(value,scale):
            raise DomainError(f'重量或货值必须大于零且最多 {scale} 位小数')
        result[k] = value
    if result.get('currency'):
        result['currency'] = result['currency'].upper()
        if not re.fullmatch('[A-Z]{3}',result['currency']):
            raise DomainError('币种需使用三位字母')
    if result.get('dimensions_cm'):
        parts = re.split(r'[xX×*\s]+',result['dimensions_cm'])
        if len(parts)!=3 or not all(re.fullmatch(r'\d+(?:\.\d+)?',v) and Decimal(v)>0 for v in parts):
            raise DomainError('请按长 × 宽 × 高填写厘米数')
    return result


def _images(old, files, data):
    updates = {}
    try:
        if files.get('main_image'):
            updates['image_url'] = _save_product_image(files['main_image'])
        elif data.get('remove_image')=='1':
            updates['image_url'] = None
        if 'keep_images' in data or files.getlist('images'):
            saved = json.loads(old.get('image_urls') or '[]')
            keep = json.loads(data.get('keep_images','[]')) if 'keep_images' in data else saved
            if not isinstance(keep,list) or any(url not in saved for url in keep):
                raise DomainError('附图已变化，请刷新')
            if len(keep)+len(files.getlist('images'))>20:
                raise DomainError('最多保留20张附图')
            keep.extend(_save_product_image(f) for f in files.getlist('images') if f.filename)
            if keep!=saved:
                updates['image_urls'] = json.dumps(keep,ensure_ascii=False) if keep else None
    except (ValueError,TypeError):
        raise DomainError('请核对图片格式') from None
    return updates


def save(data, files, pid=None):
    if not isinstance(data,dict):
        raise DomainError('请提交产品资料')
    values = _values(data)
    with transaction(write=True,read_committed=True) as cur:
        old = {}
        if pid:
            old,_ = bindings.lock(cur,pid,data.get('revision'))
            if not old['status']:
                raise DomainError('请先恢复档案')
        merged = {**old,**values}
        if not merged.get('product_name'):
            raise DomainError('请填写产品中文名')
        if merged.get('declare_value') and not merged.get('currency'):
            raise DomainError('请填写货值币种')
        if old.get('draft') and str(data.get('confirm'))=='1':
            if not all(merged.get(k) for k in ('declare_name_cn','declare_name_en','declare_value','currency')):
                raise DomainError('请核对中英文申报名、货值及币种')
            values['draft'] = 0
        if not pid:
            sku = str(data.get('seller_sku') or '').strip()
            if not sku or len(sku)>255:
                raise DomainError('请填写有效 SKU')
            item = bindings.source(cur,positive_id(data.get('shop_id'),'店铺'),sku,
                                   positive_id(data['listing_id'],'Listing') if data.get('listing_id') else None)
            if data.get('listing_id') and (item['asin'] or '') != data.get('asin',''):
                raise DomainError('Listing 已变更，请重新选择',409)
            values.update(seller_sku=sku,asin=item['asin'])
        values.update(_images(old,files,data))
        changes = {k:[old.get(k),v] for k,v in values.items() if old.get(k)!=v}
        if pid:
            if changes:
                sets = ','.join(k+'=%s' for k in changes)
                cur.execute('UPDATE products SET '+sets+',revision=revision+1 WHERE id=%s',
                            (*[values[k] for k in changes],pid))
                bindings.log(cur,pid,'edit',changes)
        else:
            cur.execute('INSERT INTO products ('+','.join(values)+') VALUES ('+','.join(['%s']*len(values))+')',
                        tuple(values.values()))
            pid = cur.lastrowid
            bindings.add(cur,pid,item,primary=True)
            bindings.log(cur,pid,'create',changes)
    return {'status':'success','data':{'id':pid},'message':'产品档案已保存'}


def archive(pid, revision, restore=False):
    with transaction(write=True,read_committed=True) as cur:
        old,_ = bindings.lock(cur,pid,revision)
        if restore and not old['status']:
            cur.execute('SELECT 1 FROM product_sales WHERE id=%s', (pid,))
            if not cur.fetchone():
                raise DomainError('旧档案没有可核实的销售归属，请先核对关联')
        cur.execute('UPDATE products SET status=%s,revision=revision+1 WHERE id=%s',(int(restore),pid))
        bindings.log(cur,pid,'restore' if restore else 'archive',{'status':[old['status'],int(restore)]})
    return {'status':'success'}
