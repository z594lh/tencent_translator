"""刊登资料建议与单件货值试算。参考金额只供核对，不自动形成发票金额。"""
import json
import math
from decimal import Decimal, ROUND_CEILING
import re

from core.money import money
from services.selling_prices.resolver import quote

# 产品字段到模型输出的唯一映射，自动和人工入口共用同一白名单。
AI_FIELDS = {
    'product_name':'product_name', 'declare_name_cn':'name_cn', 'declare_name_en':'name_en',
    'material_cn':'material_cn', 'material_en':'material_en', 'purpose':'purpose', 'hs_code':'hs_code',
}
MISSING_SQL = ' OR '.join(f"TRIM(IFNULL(p.{key},''))=''" for key in AI_FIELDS)


COLORS = {'purple':'紫色','yellow':'黄色','pink':'粉色','red':'红色','blue':'蓝色','green':'绿色',
          'black':'黑色','white':'白色','grey':'灰色','gray':'灰色','orange':'橙色','brown':'棕色',
          'beige':'米色','silver':'银色','gold':'金色','navy':'藏蓝色','transparent':'透明'}


def attributes(listing):
    raw = listing.get('attributes_json') or {}
    try:
        attrs = json.loads(raw) if isinstance(raw,str) else raw
    except ValueError:
        return {}
    return attrs if isinstance(attrs,dict) else {}


def value_estimate(listing, at):
    """只使用本店当前站点明确有效的公开普通价，不用活动、企业或建议零售价。"""
    offers = attributes(listing).get('purchasable_offer')
    if not isinstance(offers, list) or not listing.get('marketplace_id'):
        return None
    market = listing['marketplace_id']
    public = [o for o in offers if isinstance(o, dict)
              and o.get('marketplace_id', market) == market and o.get('audience', 'ALL') == 'ALL']
    if len(public) != 1:
        return None
    offer = dict(public[0])
    currency = offer.get('currency')
    if not isinstance(currency, str) or not re.fullmatch('[A-Z]{3}', currency):
        return None
    offer.pop('discounted_price', None)
    identity = {'sku': listing['sku'], 'asin': listing['asin']}
    try:
        result = quote({'products': [dict(identity, offers=[offer])]}, **identity, at=at, currency=currency)
        price = result['evidence'].get('base_price')
        if not price or price <= 0 or price >= 300000000 or price != money(price, currency):
            return None
        # 有效普通价为正数，除以三后向上取整，最低为 1。
        amount = (price / 3).to_integral_value(rounding=ROUND_CEILING)
        if amount <= 0 or amount >= 100000000:
            return None
        return {'price':format(money(price, currency), 'f'), 'amount':format(amount, 'f'), 'currency':currency}
    except (ArithmeticError, TypeError, ValueError, AttributeError, KeyError):
        return None


def variants(listing,attrs):
    if not listing.get('parent_sku') and not listing.get('variation_theme'):
        return []
    theme = (listing.get('variation_theme') or '').lower()
    parts = []
    ink = attrs.get('ink')
    if 'ink_color' in theme and isinstance(ink,list) and ink and isinstance(ink[0],dict):
        attrs = {**attrs,'ink_color':ink[0].get('color')}
    for key in ('ink_color','color','size','style','pattern','material','number_of_items','item_package_quantity'):
        if key=='color' and 'ink_color' in theme:
            continue
        if theme and key not in theme and not (key=='color' and 'colour' in theme):
            continue
        values = attrs.get(key) or attrs.get(key+'_name') or []
        if not isinstance(values,list) or not values:
            continue
        val = values[0].get('value') if isinstance(values[0],dict) else values[0]
        if isinstance(val,(str,int,float)) and str(val).strip():
            label = str(val).strip()
            if key in ('color','ink_color'):
                label = COLORS.get(label.lower(),label)
            if key in ('number_of_items','item_package_quantity') and label.isdigit():
                label += '件装'
            if label not in parts and len(label)<=60:
                parts.append(label)
    return parts


def variant_name(name,parts):
    def included(value):
        if value.casefold() in name.casefold():
            return True
        return any(value==cn and re.search(r'\b'+en+r'\b',name,re.I) for en,cn in COLORS.items())
    missing = [v for v in parts if not included(v)]
    if not missing:
        return name
    suffix = '（'+' · '.join(missing)+'）'
    return name[:200-len(suffix)]+suffix if len(suffix)<160 else name


def differences(product, listing):
    if not listing.get('listing_id') or listing.get('is_deleted'):
        return {}
    attrs = attributes(listing)
    name = product.get('product_name') or ''
    brand = (listing.get('brand') or '').strip()
    proposals = {'brand':'无' if brand.lower()=='generic' else brand,
                 'model':_extract_model_from_attrs(attrs),
                 'weight_kg':_parse_weight_kg(attrs),'dimensions_cm':_parse_dimensions_cm(attrs)}
    if name:
        proposals['product_name'] = variant_name(name,variants(listing,attrs))
    def same(k,a,b):
        if k=='weight_kg':
            return Decimal(str(a or 0))==Decimal(str(b))
        if k=='dimensions_cm':
            try:
                return [Decimal(x) for x in re.split(r'[xX×*\s]+',a or '')]==[Decimal(x) for x in b.split('*')]
            except ArithmeticError:
                return False
        return (a or '').strip()==b
    return {k:v for k,v in proposals.items() if v and not same(k,product.get(k),v)}


def _extract_model_from_attrs(attrs):
    """优先读取Listing明确提供的型号属性，不把本地生成型号当作平台来源。"""
    model_list = attrs.get('model', [])
    if not model_list:
        model_list = attrs.get('model_number', [])
    if not model_list:
        model_list = attrs.get('model_name', [])
    if not isinstance(model_list,list) or not model_list:
        return ''
    for item in model_list:
        if isinstance(item, dict) and isinstance(item.get('value'),str) and item['value']:
            return item['value']
    if isinstance(model_list, list) and len(model_list) > 0 and isinstance(model_list[0], str):
        return model_list[0]
    return ''


def _measure(raw, factors, digits):
    """未知单位、零值与异常数字留空，避免用错误量纲核算运费。"""
    if not isinstance(raw,dict) or isinstance(raw.get('value'),bool):
        return None
    factor = factors.get(str(raw.get('unit') or '').strip().lower())
    if not factor:
        return None
    try:
        value = round(float(raw.get('value')) * factor, digits)
    except (ValueError, TypeError, OverflowError):
        return None
    return value if math.isfinite(value) and 0 < value < 100000 else None


def _parse_weight_kg(attrs):
    weights = attrs.get('item_package_weight') or attrs.get('item_weight')
    if isinstance(weights,list) and weights:
        return _measure(weights[0], {'kg':1,'kilograms':1,'grams':0.001,'g':0.001,
                         'pounds':0.45359237,'lb':0.45359237,'ounces':0.028349523125,'oz':0.028349523125}, 3)


def _extract_material_cn(attrs):
    """从 attributes_json 解析出的 dict 中提取中文材质，多个用、连接"""
    material_list = attrs.get('material', [])
    if not isinstance(material_list,list):
        return ""
    values = [item['value'] for item in material_list if isinstance(item,dict) and isinstance(item.get('value'),str) and item.get('language_tag') == 'zh_CN']
    return "、".join(values)


def _parse_dimensions_cm(attrs):
    """从 attributes 中提取长宽高并转换为 cm，返回 'L*W*H' 格式字符串"""
    dims = attrs.get('item_package_dimensions') or attrs.get('item_length_width_height')
    if dims and isinstance(dims, list) and len(dims) > 0:
        d = dims[0]
        if isinstance(d, dict):
            length = _get_dim_value(d.get('length'))
            width = _get_dim_value(d.get('width'))
            height = _get_dim_value(d.get('height'))
            if length and width and height:
                return f"{length}*{width}*{height}"
    return None


def _get_dim_value(dim):
    return _measure(dim, {'inches':2.54,'in':2.54,'cm':1,'centimeters':1,
                          'millimeters':0.1,'mm':0.1,'meters':100,'m':100}, 2)
