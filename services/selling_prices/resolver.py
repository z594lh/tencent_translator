"""利润售价的纯规则；不查数据库、不改成本、不将活动再次用于实际成交。"""
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

VERSION = 'selling-price-v1'


def number(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def instant(value):
    if isinstance(value, str):
        try:value = datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError:return None
    if not isinstance(value, datetime) or value.tzinfo is None:
        return None
    return value.astimezone(timezone.utc)


def money(value, currency='USD'):
    digits = 0 if currency in ('JPY','KRW','VND','CLP') else 3 if currency in ('BHD','KWD','OMR','JOD','TND') else 2
    return value.quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP)


def outcome(quantity, currency, amount=None, *, status='unavailable', source='none', reasons=(), evidence=None):
    return {'version':VERSION,'quantity':quantity,'currency':currency,'line_amount':amount,
            'unit_price':amount/quantity if amount is not None and quantity > 0 else None,
            'status':status,'source':source,'reason_codes':list(reasons),'evidence':evidence or {}}


def active(schedule, at):
    """缺时区或不完整区间不作有效排期；结束时刻不再适用。"""
    start, end = schedule.get('startDate',schedule.get('start_at')), schedule.get('endDate',schedule.get('end_at'))
    left, right = instant(start) if start else None, instant(end) if end else None
    if (start and left is None) or (end and right is None):
        return None
    return (left is None or left <= at) and (right is None or at < right)


def matches_product(item, sku, asin):
    """官方selection可仅给SKU或仅给ASIN；同时给出时必须两者均匹配。"""
    return bool(item.get('sku') or item.get('asin')) and (not item.get('sku') or item['sku'] == sku) and (not item.get('asin') or item['asin'] == asin)


def quote(payload, *, sku, asin, at, quantity=1, currency='USD', audience='ALL', snapshot_id=None,
          retrospective=False):
    """只估算能确定的报价/活动；券领取、买赠、未知资格及叠加不猜测。"""
    evidence = {'snapshot_id':snapshot_id, 'promotion_candidates':[]}
    def unavailable(code):return outcome(quantity,currency,reasons=[code],evidence=evidence)
    at = instant(at)
    if at is None or type(quantity) is not int or quantity <= 0 or audience not in ('ALL','B2B'):
        return unavailable('invalid_quote_scope')
    products = [p for p in payload.get('products',[]) if p.get('sku')==sku and p.get('asin')==asin]
    if len(products)!=1:
        return unavailable('product_identity_unconfirmed')
    offers = [offer for offer in products[0].get('offers', []) if offer.get('currency') == currency]
    # 企业专享报价是附加报价。没有配置时，企业买家也可以按公开报价购买。
    offer_audience = audience
    if audience == 'B2B' and not any(offer.get('audience') == 'B2B' for offer in offers):
        offer_audience = 'ALL'
        evidence['offer_audience'] = offer_audience
    base=[];sale=[]
    for offer in offers:
        if offer.get('audience','ALL')!=offer_audience:
            continue
        bounds = {key: (offer[key].get('value') if isinstance(offer.get(key),dict) else offer.get(key))
                  for key in ('start_at','end_at') if key in offer}
        state = active(bounds, at)
        if state is None:return unavailable('invalid_offer_schedule')
        if not state:continue
        if offer.get('quantity_discount_plan'):
            return unavailable('quantity_discount_unconfirmed')
        if offer.get('automated_pricing_merchandising_rule_plan'):
            return unavailable('automated_price_unconfirmed')
        for field, target in (('our_price',base),('discounted_price',sale)):
            for entry in offer.get(field,[]) or []:
                if set(entry)!={'schedule'}:return unavailable('unsupported_offer_structure')
                for schedule in entry.get('schedule',[]):
                    state=active(schedule,at)
                    if state is None:return unavailable('invalid_offer_schedule')
                    if not state:continue
                    value=number(schedule.get('value_with_tax'))
                    if value is None or value < 0:return unavailable('invalid_offer_price')
                    if field=='discounted_price' and value in base:
                        continue
                    if field=='discounted_price' and (not schedule.get('start_at') or not schedule.get('end_at')):
                        return unavailable('discount_schedule_unconfirmed')
                    target.append(value)
    if len(set(base))!=1 or len(set(sale))>1:
        return unavailable('base_price_missing_or_conflicting')
    price=base[0];source='listing';candidates=[]
    if sale:
        if sale[0]>price:return unavailable('discount_above_base')
        candidates.append(('listing_discount',sale[0]))
    for promotion in payload.get('promotions',[]):
        # 快照是在当时已发布版本上形成，过期时间按下单时刻判断。
        if promotion.get('status') not in ('RUNNING','UPCOMING'):
            continue
        schedule = promotion.get('schedule') or {}
        state=active(schedule,at)
        if state is None:return unavailable('invalid_promotion_schedule')
        if not state:continue
        selection=promotion.get('selection') or {}
        if selection.get('type')=='CATALOG':
            exclusions = ((selection.get('selectionDetails') or {}).get('rules') or {}).get('excludedItems') or []
            if any(matches_product(x, sku, asin) for x in exclusions):continue
            return unavailable('catalog_selection_unconfirmed')
        if selection.get('type')!='ITEMS':return unavailable('catalog_selection_unconfirmed')
        items=(selection.get('selectionDetails') or {}).get('items',[])
        matched=[x for x in items if matches_product(x, sku, asin)]
        if not matched:continue
        if retrospective and not (instant(schedule.get('startDate')) and instant(schedule.get('endDate'))):
            return unavailable('historical_promotion_schedule_unconfirmed')
        if len(matched)!=1:return unavailable('promotion_item_conflict')
        evidence['promotion_candidates'].append({k:promotion.get(k) for k in
            ('promotionId','promotionTitle','promotionType','status','schedule','customerSegments','purchaseRequirements')})
        evidence['promotion_candidates'][-1].update(benefit=matched[0].get('benefit'), budget=matched[0].get('budget'))
        issues = (promotion.get('issues') or []) + ((selection.get('selectionDetails') or {}).get('issues') or [])
        if any(x.get('severity') == 'ERROR' for x in issues):
            return unavailable('promotion_validation_issues')
        # 未知Prime/品牌人群等资格不能套到所有买家；订单已成交分支不受此限制。
        if promotion.get('customerSegments') or promotion.get('customerSegment') or promotion.get('purchaseRequirements'):
            return unavailable('customer_or_purchase_eligibility_unconfirmed')
        if promotion.get('promotionType') not in ('PRICE_DISCOUNT','DEAL') or audience!='ALL':
            return unavailable('conditional_promotion_unconfirmed')
        benefit=matched[0].get('benefit') or {};value=None
        maximum = benefit.get('perCustomerUses')
        if maximum is not None and (type(maximum) is not int or quantity > maximum):
            return unavailable('promotion_quantity_eligibility_unconfirmed')
        if benefit.get('type')=='FIXED_PRICE':
            fixed=benefit.get('price') or {}
            if fixed.get('currencyCode')==currency:value=number(fixed.get('amount'))
        elif benefit.get('type')=='DISCOUNTED_PRICE':
            discount=benefit.get('discount') or {}
            if discount.get('type')=='PERCENTAGE_OFF':
                percent=number(discount.get('percentOff'))
                if percent is not None and 0<=percent<=100:value=money(price*(1-percent/100),currency)
            elif discount.get('type')=='AMOUNT_OFF':
                amount=discount.get('amountOff') or discount.get('amount')
                if isinstance(amount,dict):
                    if amount.get('currencyCode')!=currency:return unavailable('promotion_currency_mismatch')
                    amount=amount.get('amount')
                elif discount.get('currencyCode')!=currency:return unavailable('promotion_currency_mismatch')
                amount=number(amount)
                if amount is not None and amount>=0:value=price-amount
        if value is None or not 0<=value<=price:return unavailable('unsupported_promotion_benefit')
        candidates.append((promotion['promotionId'],value))
    if len(candidates)>1:return unavailable('promotion_stacking_unconfirmed')
    if candidates:source,price=candidates[0]
    return outcome(quantity,currency,money(price*quantity,currency),status='estimated',source=source,
                   reasons=['business_standard_offer'] if offer_audience != audience else (),
                   evidence={**evidence,'base_price':base[0],'audience':audience})


def financial_amount(item, currency):
    """仅取商品本金净额和独立商品优惠，不扣FBA/佣金、运费或税。"""
    amount=None;extra=Decimal(0)
    for part in item.get('breakdowns',[]) or []:
        kind=part.get('breakdownType');value=part.get('breakdownAmount') or {}
        if kind not in ('ProductCharges','PromoRebates'):continue
        if value.get('currencyCode')!=currency:return None,'financial_currency_mismatch'
        if kind=='ProductCharges':
            if amount is not None:return None,'multiple_product_charge_groups'
            # ProductCharges也可能有Shipping/GiftWrap等子项，仅商品本金用于本入口。
            principal = [x for x in part.get('breakdowns',[]) if x.get('breakdownType') in ('OurPricePrincipal','Principal')]
            if len(principal) != 1:return None,'financial_principal_unconfirmed'
            principal_value = principal[0].get('breakdownAmount') or {}
            if principal_value.get('currencyCode') != currency:return None,'financial_currency_mismatch'
            amount=number(principal_value.get('currencyAmount'))
        else:
            children=part.get('breakdowns') or []
            if not children and number(value.get('currencyAmount'))!=0:return None,'unknown_promotion_adjustment'
            for child in children:
                name=child.get('breakdownType');v=child.get('breakdownAmount') or {}
                if name in ('ShippingDiscount','ShippingDiscountTax','PromotionDiscountTax'):continue
                if name not in ('PrincipalDiscount','PromotionDiscount','ItemPromotionDiscount','ItemDiscount'):
                    return None,'unknown_promotion_adjustment'
                value=number(v.get('currencyAmount'))
                if v.get('currencyCode')!=currency or value is None:return None,'financial_discount_invalid'
                extra+=value
    if amount is None or amount+extra<0:return None,'financial_product_amount_missing'
    return amount+extra,None


def resolve(*, quantity=1, currency='USD', order_amount=None, order_discount=None,
            financial=None, projected=None, payload=None, sku='', asin='', at=None, audience='ALL',
            manual_price=None, mode='current', snapshot_id=None, retrospective=False,
            free_fba_replacement=False):
    """所有利润售价的公开规则入口：实际 > 订单 > 可确认活动暂估；人工假设独立。"""
    if type(quantity) is not int or quantity<=0:
        return outcome(quantity,currency,reasons=['invalid_quantity'])
    if mode=='scenario':
        price=number(manual_price)
        if price is None or price<=0:return outcome(quantity,currency,reasons=['invalid_scenario_price'])
        return outcome(quantity,currency,price*quantity,status='scenario',source='manual_assumption')
    if projected is not None:
        # 统一账本已按 financial_amount 解析，补发仍需要订单端证据。
        if free_fba_replacement and projected['zero_replacement']:
            return outcome(quantity,currency,Decimal(0),status='actual',source='fba_replacement_financial')
        error = projected['price_issue']
        return outcome(quantity,currency,projected['sales'],status='unavailable' if error else 'actual',
                       source='financial',reasons=[error] if error else [])
    if financial is not None:
        # 补发财务行可能只返回明确的0合计。只识别补发，普通订单的净打款不能替代商品价。
        total = financial.get('totalAmount') or {}
        if (free_fba_replacement and not financial.get('breakdowns')
                and number(total.get('currencyAmount')) == 0 and total.get('currencyCode') in (None, currency)):
            return outcome(quantity, currency, Decimal(0), status='actual', source='fba_replacement_financial')
        amount,error=financial_amount(financial,currency)
        return outcome(quantity,currency,amount,status='actual' if error is None else 'unavailable',source='financial',reasons=[error] if error else [])
    if order_amount is not None:
        amount=number(order_amount);discount=number(order_discount) if order_discount is not None else Decimal(0)
        if amount is None or discount is None or discount<0 or amount<discount:
            return outcome(quantity,currency,reasons=['invalid_order_amount'])
        return outcome(quantity,currency,amount-discount,status='actual',source='order_item')
    if free_fba_replacement:
        return outcome(quantity, currency, Decimal(0), status='estimated', source='fba_replacement_order')
    if payload is None:return outcome(quantity,currency,reasons=['price_snapshot_unavailable'])
    return quote(payload,sku=sku,asin=asin,at=at,quantity=quantity,currency=currency,audience=audience,
                 snapshot_id=snapshot_id,retrospective=retrospective)
