"""离线重建已发布的经营日期，不改变平台流水、库存和历史负责人。"""
from services.amazon_finance.accounts import accounts, active_account
from services.business_reports.daily import write_order_day
from services.business_reports.sku_sales import generate_sku_sales
from .calendar import bounds, closed_day, supported, purchase_day


def dates(cur, a):
    cur.execute("""SELECT MAX(report_date) last_day FROM report_business
        WHERE shop_id=%s AND report_type='daily' AND report_date<=%s""",(a.id,closed_day(a.zone)))
    last = cur.fetchone()['last_day']
    if not last:
        return []
    cur.execute("""SELECT report_date FROM report_business WHERE shop_id=%s AND report_type='daily'
        AND report_date<=%s UNION SELECT report_date FROM sku_profit WHERE shop_id=%s AND report_date<=%s
        UNION SELECT DISTINCT report_date FROM amazon_ads_raw_reports
        WHERE shop_id=%s AND report_date<=%s AND report_type='spCampaigns'""",(a.id,last)*3)
    days = {r['report_date'] for r in cur.fetchall()}
    cur.execute("""SELECT DISTINCT purchase_date FROM amazon_orders WHERE shop_id=%s AND marketplace_id=%s
        AND purchase_date<%s AND order_status NOT IN ('Canceled','PendingAvailability')""",
        (a.id,a.market,bounds(last,zone=a.zone)[1]))
    days.update(purchase_day(r['purchase_date'],a.zone) for r in cur.fetchall())
    return sorted(days)


def rebuild(db, shop_id=None, apply=False):
    """停写期间每店一个事务，默认试算回滚；滚动汇总只更新最新快照。"""
    with db.cursor() as cur:
        shops = [(sid,a) for sid,_,a in accounts(cur) if shop_id is None or sid==shop_id]
    db.rollback()
    if not shops:
        raise ValueError('找不到启用店铺')
    for sid,a in shops:
        if not supported(a):
            raise ValueError(f'店铺 {sid} 身份不明确或不支持美国站美元核算')
        try:
            with db.cursor() as cur:
                if active_account(cur,sid).scope != a.scope:
                    raise ValueError('重建前店铺身份已变化，请重新核对')
                days = dates(cur,a)
                if not days:
                    print(f'店铺 {sid} 尚无已发布日报，跳过')
                    db.rollback()
                    continue
                for day in days:
                    write_order_day(db,cur,sid,str(day))
                cur.execute("""SELECT COUNT(*) days_checked,SUM(verified_qty) verified,SUM(pending_qty) pending,
                    SUM(missing_prices) missing,SUM(ads_ready=0) ads_missing
                    FROM report_business_checks WHERE scope_id=%s AND report_date BETWEEN %s AND %s""",
                    (a.scope,days[0],days[-1]))
                print(f'店铺 {sid} {days[0]} 至 {days[-1]}',cur.fetchone())
            if apply:
                db.commit()
                generate_sku_sales(str(days[-1]),shop_id=sid)
            else:
                db.rollback()
        except Exception:
            db.rollback()
            raise

