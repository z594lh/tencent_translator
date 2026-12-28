"""库存策略按站点和 SKU 覆盖，删除覆盖恢复继承。"""
import json

from .repository import session

DEFAULT = dict(speed='weighted',urgent=7,low=40,slow=90,idle=30,production=10,
               domestic=5,shipping=30,receiving=5,safety=10)


def validate(data):
    if not isinstance(data,dict) or set(data)!=set(DEFAULT) or data['speed'] not in ('weighted','7','14','30'):
        raise ValueError('策略字段或销售速度不合法')
    for key in DEFAULT.keys()-{'speed'}:
        if type(data[key]) is not int or not 0<=data[key]<=365:
            raise ValueError('天数须为 0 到 365 的整数')
    if not (0<data['urgent']<data['low']<data['slow'] and data['idle']>0 and target(data)>0):
        raise ValueError('须满足 0 < 紧急 < 低库存 < 积压，无销量天数和目标覆盖天数须为正')
    return data


def target(p):
    return sum(p[k] for k in ('production','domestic','shipping','receiving','safety'))


def policies(cur,a):
    cur.execute('SELECT seller_sku,settings FROM amazon_inventory_policies WHERE binding_key=%s',(a.scope,))
    return {r['seller_sku']:validate(json.loads(r['settings'])) for r in cur.fetchall()}


def get(cur,a,sku):
    choices = policies(cur,a)
    parent = choices.get('',DEFAULT) if sku else DEFAULT
    return dict(settings=choices.get(sku,parent),inherited=parent,custom=sku in choices)


def save(sid,sku,data,actor):
    with session(sid,write=True) as (_,cur,a):
        if sku:
            cur.execute("""SELECT id FROM v_inventory_classified
                WHERE binding_key=%s AND seller_sku=%s AND catalog_state='active'""",(a.scope,sku))
            if not cur.fetchone():
                raise ValueError('仅有效商品可以单独设置补货策略')
        if data.get('reset') is True:
            cur.execute('DELETE FROM amazon_inventory_policies WHERE binding_key=%s AND seller_sku=%s',(a.scope,sku))
        else:
            cur.execute("""INSERT INTO amazon_inventory_policies
                (shop_id,binding_key,seller_sku,settings,updated_by,updated_at) VALUES (%s,%s,%s,%s,%s,UTC_TIMESTAMP())
                ON DUPLICATE KEY UPDATE settings=VALUES(settings),updated_by=VALUES(updated_by),updated_at=UTC_TIMESTAMP()""",
                (sid,a.scope,sku,json.dumps(validate(data.get('settings'))),actor))
        return get(cur,a,sku)
