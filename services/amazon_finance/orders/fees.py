"""
统一账本订单商品费用。配送费与佣金的利润口径保留原规则。

兼容 FBAPerUnitFulfillmentFee 的两种结构（2026-07-30 起 Amazon 开始叠加 Promo 抵扣）:
  - 普通:     顶层 breakdownAmount 即真实费用（负数），子项只有 Base
  - 促销:     顶层为 Base + Promo 净额（可能为 0），真实费用在子项 Base（负数）中
  规则: 子项存在时取子项负数之和（真实扣费，Promo 为正不计入）；
        子项为空时回退读顶层负数。

"""
from decimal import Decimal, ROUND_HALF_UP
from ..accounts import active_account


def fee_quote(cur,shop_id,sku):
    """只允许同店当前身份、同币种的实际费率参与估算。"""
    if not shop_id:
        return None
    cur.execute("""SELECT fba_fee,commission_rate,real_fba_fee,real_commission_rate,real_scope_id,currency
        FROM amazon_product_fees WHERE shop_id=%s AND sku=%s""",(shop_id,sku))
    row = cur.fetchone()
    if not row:
        return None
    return scoped_fee(row, active_account(cur,shop_id))


def scoped_fee(row, account):
    # 单笔查询与批量试算共用账户校验，缺少正确范围时不用实收费率。
    if row['currency']!=account.currency or account.currency!='USD':
        return None
    if row['real_scope_id'] and row['real_scope_id']!=account.scope:
        return None
    if not row['real_scope_id']:
        row['real_fba_fee'] = row['real_commission_rate'] = None
    return row


def _negative_children_or_top(sub):
    """取子项中负数之和; 无子项时取顶层负数绝对值。"""
    children = sub.get("breakdowns", []) or []
    if children:
        total = Decimal(0)
        for ch in children:
            amt = Decimal(str((ch.get("breakdownAmount") or {}).get("currencyAmount", 0)))
            if amt < 0:
                total += abs(amt)
        return total
    amt = Decimal(str((sub.get("breakdownAmount") or {}).get("currencyAmount", 0)))
    return abs(amt) if amt < 0 else Decimal(0)


def extract_fba_commission(amazon_fees_breakdown):
    """从单个 AmazonFees breakdown 提取 (fba_fee, commission)，均为正数。"""
    fba = commission = Decimal(0)
    for sub in (amazon_fees_breakdown.get("breakdowns", []) or []):
        st = sub.get("breakdownType", "")
        if st.startswith("FBAPer"):
            fba += _negative_children_or_top(sub)
        elif st == "Commission":
            commission += _negative_children_or_top(sub)
    return fba, commission


def extract_fees_from_items(items):
    """从 items_json 数组提取 (product_charges, fba_fees, commission)，均为正数。"""
    pc = fba = commission = Decimal(0)
    for item in (items or []):
        for bd in (item.get("breakdowns", []) or []):
            bt = bd.get("breakdownType", "")
            if bt == "ProductCharges":
                subs = bd.get("breakdowns", []) or []
                if subs:
                    for sub in subs:
                        amt = Decimal(str((sub.get("breakdownAmount") or {}).get("currencyAmount", 0)))
                        if amt > 0:
                            pc += amt
                else:
                    amt = Decimal(str((bd.get("breakdownAmount") or {}).get("currencyAmount", 0)))
                    if amt > 0:
                        pc += amt
            elif bt == "AmazonFees":
                f, c = extract_fba_commission(bd)
                fba += f
                commission += c
    return pc,fba,commission


def refresh_rates(cur,a,skus=None):
    """从当前账本选每个 SKU 最新的有效发货样本。两种费率独立取样，缺项不覆盖为零。"""
    if skus is not None and not skus:
        return
    clause = ' AND sku IN %s' if skus is not None else ''
    extra = (tuple(skus),) if skus is not None else ()
    cur.execute('''UPDATE amazon_product_fees SET real_fba_fee=NULL,real_commission_rate=NULL,real_scope_id=NULL
        WHERE shop_id=%s AND (real_scope_id IS NOT NULL OR real_fba_fee IS NOT NULL
        OR real_commission_rate IS NOT NULL)'''+clause,(a.id,*extra))
    # 暂缓款的到账日可能比最近一次发货晚，按原交易时间取样，到账副本优先。
    cur.execute('''SELECT i.sku,i.asin,i.quantity,i.fba,i.commission,i.charges
        FROM amazon_finance_order_items i JOIN amazon_finance_events e USING(scope_id,transaction_id)
        LEFT JOIN amazon_finance_events d ON d.scope_id=e.scope_id AND d.transaction_id=e.deferred_id
            AND d.kind=e.kind AND d.currency=e.currency AND d.order_id=e.order_id
        WHERE i.scope_id=%s AND e.currency=%s AND e.kind='Shipment' AND i.quantity>0
        AND i.sku IS NOT NULL AND e.status IN ('RELEASED','DEFERRED','DEFERRED_RELEASED')'''+clause+'''
        ORDER BY COALESCE(d.posted_at,e.posted_at) DESC,(e.status='RELEASED') DESC,
                 e.transaction_id DESC,i.item_no''',(a.scope,a.currency,*extra))
    latest = {}
    for row in cur.fetchall():
        sku = row['sku']
        if len(sku)>50:
            raise ValueError('商品编码超出费率缓存范围')
        info = latest.setdefault(sku,dict(asin=row['asin'] or '',fba=None,rate=None))
        if info['fba'] is None and row['fba']:
            info['fba'] = (row['fba']/row['quantity']).quantize(Decimal('.01'),rounding=ROUND_HALF_UP)
        if info['rate'] is None and row['charges'] and row['commission']:
            rate = row['commission']/row['charges']
            if 0<rate<=1:
                info['rate'] = rate.quantize(Decimal('.0001'),rounding=ROUND_HALF_UP)
    values = [(a.id,sku,r['asin'],r['fba'],r['rate'],a.currency,a.scope)
              for sku,r in latest.items() if r['fba'] is not None or r['rate'] is not None]
    if values:
        cur.executemany('''INSERT INTO amazon_product_fees
            (shop_id,sku,asin,commission_rate,fba_fee,real_fba_fee,real_commission_rate,currency,real_scope_id,fetched_at)
            VALUES (%s,%s,%s,0.15,0,%s,%s,%s,%s,NOW())
            ON DUPLICATE KEY UPDATE real_fba_fee=VALUES(real_fba_fee),
            real_commission_rate=VALUES(real_commission_rate),real_scope_id=VALUES(real_scope_id)''',values)
