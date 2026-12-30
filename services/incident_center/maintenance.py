"""由 Cron Worker 的独立低频线程处理。通知不占用任务领取线程、业务锁或数据库事务。"""
from datetime import datetime, timedelta
import logging
import os
from threading import Event, Thread

from core.database import transaction
from . import _connect, report

log = logging.getLogger(__name__)


def prune():
    # 仅清理连续关闭 90 天的已解决记录。忽略规则、待办和跟进中的记录长期保留。
    with transaction(write=True,connect=_connect) as cur:
        cur.execute('SET SESSION innodb_lock_wait_timeout=1')
        cur.execute("""SELECT id FROM system_incidents WHERE state='resolved'
            AND closed_at<DATE_SUB(UTC_TIMESTAMP(),INTERVAL 90 DAY)
            AND last_seen<DATE_SUB(UTC_TIMESTAMP(),INTERVAL 90 DAY) ORDER BY closed_at LIMIT 50 FOR UPDATE""")
        ids = tuple(r['id'] for r in cur.fetchall())
        if ids:
            for table in ('system_incident_occurrences','system_incident_actions'):
                cur.execute('DELETE FROM '+table+' WHERE incident_id IN %s',(ids,))
            cur.execute('DELETE FROM system_incidents WHERE id IN %s',(ids,))
        return len(ids)


def notify(send):
    with transaction(write=True,connect=_connect) as cur:
        cur.execute('SET SESSION innodb_lock_wait_timeout=1')
        cur.execute("""SELECT id,module,code,shop_id,attempts FROM system_incidents
            WHERE notify_at<=UTC_TIMESTAMP(3) AND attempts<3 AND severity='critical' AND state IN ('open','working')
            ORDER BY notify_at LIMIT 10 FOR UPDATE""")
        alerts = cur.fetchall()
        if not alerts:
            return
        # 给本批留出发送时间，临时失败后延迟重试，避免每次心跳重复提醒。
        lease = datetime.utcnow().replace(microsecond=0)+timedelta(minutes=15)
        cur.execute("""UPDATE system_incidents SET attempts=attempts+1,notify_at=%s
            WHERE id IN %s""",(lease,tuple(r['id'] for r in alerts)))
    lines = [f"#{r['id']} {r['module']} / {r['code']} · "+(f"店铺 {r['shop_id']}" if r['shop_id'] else '系统')
             for r in alerts]
    try:
        ok = send('ERP 严重异常，请查看系统 · 异常处理中心\n'+'\n'.join(lines))
    except Exception:
        ok = False
    if not ok:
        log.warning('异常中心企业微信发送未确认，保留页面记录')
        # 只记普通警告，不能让通知通道故障递归触发严重异常通知。
        report('notifications', 'alert_unconfirmed', '严重异常的企业微信通知发送未确认',
               level='warning', stage='incident_alert', ref=tuple(sorted(r['id'] for r in alerts)))
    with transaction(write=True,connect=_connect) as cur:
        cur.execute("""UPDATE system_incidents SET notify_at=NULL WHERE notify_at=%s
            AND id IN %s AND (%s OR attempts>=3)""",(lease,tuple(r['id'] for r in alerts),bool(ok)))


def start():
    stop = Event()

    def run():
        cycles = 0
        while not stop.wait(30):
            try:
                if cycles % 120 == 0:
                    prune()
                if os.getenv('INCIDENT_WECOM_ENABLED','').lower() in ('1','true','yes'):
                    from integrations.wecom import send_text
                    notify(send_text)
            except Exception as exc:
                log.warning('异常中心维护暂不可用 %s',type(exc).__name__)
            cycles += 1

    try:
        Thread(target=run,name='incident-maintenance',daemon=True).start()
    except Exception as exc:
        log.warning('异常中心维护线程未能启动 %s',type(exc).__name__)
    return stop
