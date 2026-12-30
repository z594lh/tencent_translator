"""周转任务日志及单店事务。"""
from datetime import datetime
from core.database import get_db_connection
from services.notifications.events import fire
from services.inventory import turnover
from services.business_reports.repository import _log_generation_start, _log_generation_end, _get_active_shops


def generate_inventory_turnover(shop_id=None, *, notify=True):
    """报表与库存工作台使用同一套库存风险计算。各店事务独立，通知只在提交后发送。"""
    with get_db_connection() as conn, conn.cursor() as cur:
        shops = _get_active_shops(cur, shop_id)
    total, failed = 0, []
    for sid in shops:
        period = datetime.now().strftime('%Y-%m-%d')
        log_id = _log_generation_start('inventory_turnover', period, sid)
        try:
            count, warnings = turnover.rebuild(sid)
        except Exception as exc:
            if log_id:
                _log_generation_end(log_id, 'failed', 0, str(exc)[:500])
            failed.append(str(sid))
            continue
        total += count
        if log_id:
            _log_generation_end(log_id, 'success', count)
        if notify and warnings:
            first = warnings[0]
            fire('inventory_turnover_warning', shop_id=sid, shop=first['shop_name'],
                 market=first['market'], scope=first['binding_key'],
                 period=str(first['sales_end']), warnings=warnings)
    if failed:
        raise RuntimeError('以下店铺库存周转未更新，请检查生成日志：'+','.join(failed))
    return {"status":"success", "affected_rows":total, "shops_processed":len(shops)}
