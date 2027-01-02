"""店铺清关资料。导出选择器仅提供主体与版本，税号只在维护页和发票生成时读取。"""
import re
from core.database import transaction
from core.validation import DomainError, positive_id
from services.permissions.shop_scope import current, resolve
from services.permissions.authority import active_codes


def profiles(shop_id, *, choices=False):
    current().require(shop_id)
    with transaction() as cur:
        fields = "CONCAT(id,':',revision) choice" if choices else "id,revision,active,vat_number,eori_number"
        cur.execute(f"""SELECT entity,country,{fields} FROM shop_customs_profiles
            WHERE shop_id=%s {'AND active=1' if choices else ''}
            ORDER BY active DESC,country,entity""",(shop_id,))
        return list(cur.fetchall())


def save(shop_id, data, pid=None):
    if not isinstance(data,dict):
        raise DomainError('请提供清关资料')
    def field(key,limit):
        val = data.get(key)
        if val is None:
            return ''
        if not isinstance(val,str) or len(val.strip())>limit or any(ord(c)<32 for c in val):
            raise DomainError('资料格式或长度异常')
        return val.strip()
    country,entity = field('country',2).upper(),field('entity',160)
    vat,eori = field('vat_number',50),field('eori_number',50)
    active = data.get('active',1)
    if not re.fullmatch('[A-Z]{2}',country) or not entity or active not in (0,1):
        raise DomainError('请填写主体名称和两位目的国代码')
    if not (vat or eori) or any(v and not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9 ./-]*',v) for v in (vat,eori)):
        raise DomainError('请核实登记号码，至少填写一项')
    actor = current().actor
    with transaction(write=True,read_committed=True) as cur:
        if not actor or not {'shops:page','shops:customs'}<=active_codes(cur,actor,lock=True):
            raise DomainError('没有维护清关资料的权限',403)
        resolve(cur,actor).require(shop_id)
        cur.execute('SELECT id FROM amazon_shops WHERE id=%s FOR UPDATE',(shop_id,))
        if not cur.fetchone():
            raise DomainError('未找到店铺',404)
        cur.execute("""SELECT id FROM shop_customs_profiles WHERE shop_id=%s AND entity=%s
            AND country=%s AND id<>%s""",(shop_id,entity,country,pid or 0))
        if cur.fetchone():
            raise DomainError('该主体在此目的国已有资料，请编辑原记录',409)
        args = (entity,country,vat or None,eori or None,int(active),actor,shop_id)
        if pid:
            cur.execute("""UPDATE shop_customs_profiles SET entity=%s,country=%s,vat_number=%s,eori_number=%s,
                active=%s,updated_by=%s,updated_at=UTC_TIMESTAMP(),revision=revision+1
                WHERE shop_id=%s AND id=%s AND revision=%s""",(*args,pid,positive_id(data.get('revision'),'资料版本')))
            if not cur.rowcount:
                raise DomainError('资料已变化或不可访问，请重新打开',409)
        else:
            cur.execute("""INSERT INTO shop_customs_profiles(entity,country,vat_number,eori_number,
                active,updated_by,shop_id,updated_at) VALUES (%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP())""",args)


def validate_choice(cur, shop_id, choice):
    if choice in (None,''):
        return
    if not isinstance(choice,str) or not re.fullmatch(r'[1-9][0-9]{0,9}:[1-9][0-9]{0,9}',choice):
        raise ValueError('请重新选择清关主体')
    cur.execute("""SELECT 1 FROM shop_customs_profiles
        WHERE shop_id=%s AND active=1 AND id=%s AND revision=%s""",(shop_id,*choice.split(':')))
    if not cur.fetchone():
        raise ValueError('清关主体不可用或已更新，请重新选择')


def for_shipment(cur, shop_id, country, choice, batch_versions=None):
    """无选择时仅匹配本店该目的国唯一主体，不根据站点推断实际进口方。"""
    validate_choice(cur,shop_id,choice)
    cur.execute("""SELECT country,vat_number,eori_number,CONCAT(id,':',revision) choice
        FROM shop_customs_profiles WHERE shop_id=%s AND active=1""",(shop_id,))
    rows = cur.fetchall()
    country = (country or '').strip().upper()
    if rows and not country:
        raise ValueError('货件缺少目的国，无法核对清关资料')
    matched = [r for r in rows if r['country']==country and (not choice or choice==r['choice'])]
    if choice and not matched:
        raise ValueError('清关资料与货件目的国不一致，请重新选择')
    if len(matched)>1:
        raise ValueError('目的国有多个清关主体，请指定本次实际使用的主体')
    result = matched[0] if matched else {}
    if batch_versions is not None:
        # 同一批次同一目的国不能混用不同版本，未配置变为已配置也须中止。
        version = result.get('choice')
        if batch_versions.setdefault((shop_id,country),version) != version:
            raise ValueError('批量导出期间清关资料已变化，请核对后重新导出')
    return result
