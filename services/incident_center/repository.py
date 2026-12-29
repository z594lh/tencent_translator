"""异常的独立存储。唯一键串行化相同异常，处理和重开共用一把行锁。"""
import json
from itertools import groupby


def transition(cur, row, state, note, actor=None):
    cur.execute("""INSERT INTO system_incident_actions
        (incident_id,actor_id,from_state,to_state,note,created_at)
        VALUES (%s,%s,%s,%s,%s,UTC_TIMESTAMP(3))""",
        (row['id'],actor,row['state'],state,note))
    cur.execute("""UPDATE system_incidents SET state=%s,version=version+1,
        closed_at=IF(%s IN ('resolved','ignored'),UTC_TIMESTAMP(3),NULL),
        notify_at=CASE WHEN %s IN ('resolved','ignored') THEN NULL
                       WHEN severity='critical' AND %s='open' THEN UTC_TIMESTAMP(3) ELSE notify_at END,
        attempts=IF(%s='open',0,attempts) WHERE id=%s""",
        (state,state,state,state,state,row['id']))


def record(cur, module, shop, market, group, events):
    remaining = {}
    if group:
        cur.execute("""SELECT incident_id,entity_key FROM system_incident_occurrences
            WHERE batch_key=%s AND active=1""",(group,))
        remaining = {(r['incident_id'],r['entity_key']) for r in cur.fetchall()}
    # 同一原因只加锁一次。大量 SKU 按唯一键顺序批量写入，避免逐单往返数据库。
    ordered = sorted(events, key=lambda event: event[:2])
    for fingerprint, items in groupby(ordered, key=lambda event: event[0]):
        batch = list(items)
        _, _, code, title, level, _ = batch[0]
        cur.execute("""INSERT INTO system_incidents
                (fingerprint,module,code,title,severity,shop_id,marketplace,first_seen,last_seen,notify_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3),
                    IF(%s='critical',UTC_TIMESTAMP(3),NULL))
                ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id)""",
                (fingerprint,module,code[:80],title[:160],level,shop,market,level))
        cur.execute('SELECT id,state FROM system_incidents WHERE fingerprint=%s FOR UPDATE',(fingerprint,))
        row = cur.fetchone()
        if row['state']=='resolved':
            transition(cur,row,'open','再次发生，自动重新打开')
        iid = row['id']
        cur.execute("""UPDATE system_incidents SET hits=hits+%s,version=version+1,last_seen=UTC_TIMESTAMP(3)
            WHERE id=%s""",(len(batch),iid))
        cur.executemany("""INSERT INTO system_incident_occurrences
            (incident_id,entity_key,batch_key,first_seen,last_seen,context_json)
            VALUES (%s,%s,%s,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3),%s)
            ON DUPLICATE KEY UPDATE last_seen=UTC_TIMESTAMP(3),hits=hits+1,active=1,
                context_json=VALUES(context_json)""",
            [(iid,entity,group,json.dumps(detail,ensure_ascii=False)) for _,entity,_,_,_,detail in batch])
        if group:
            remaining.difference_update((iid,event[1]) for event in batch)
    for iid in sorted({i for i,_ in remaining}):
        cur.execute('SELECT id,state FROM system_incidents WHERE id=%s FOR UPDATE',(iid,))
        row = cur.fetchone()
        if not row:
            continue
        cur.execute("""UPDATE system_incident_occurrences SET active=0
            WHERE incident_id=%s AND batch_key=%s AND entity_key IN %s""",
            (iid,group,tuple(k for i,k in remaining if i==iid)))
        if cur.rowcount:
            cur.execute('UPDATE system_incidents SET version=version+1 WHERE id=%s',(iid,))
        cur.execute('SELECT 1 FROM system_incident_occurrences WHERE incident_id=%s AND active=1 LIMIT 1',(iid,))
        if not cur.fetchone() and row['state'] in ('open','working'):
            transition(cur,row,'resolved','同一检查范围复核通过，全部影响记录已恢复')
