"""按店铺授权筛选的异常列表。以北京时间显示，数据库和过滤边界均用 UTC。"""
from datetime import datetime, timedelta
import json
from core.database import transaction
from services.permissions.shop_scope import current as shop_scope

FIELDS = """i.id,i.module,i.code,i.title,i.severity,i.shop_id,i.marketplace,i.state,
    i.hits,i.version,i.first_seen,i.last_seen,i.closed_at,s.shop_name,
    (SELECT COUNT(*) FROM system_incident_occurrences o WHERE o.incident_id=i.id) affected,
    (SELECT COUNT(*) FROM system_incident_occurrences o WHERE o.incident_id=i.id AND o.active=1) outstanding"""
SOURCE = ' FROM system_incidents i LEFT JOIN amazon_shops s ON s.id=i.shop_id '


def display(row):
    for key,value in row.items():
        if isinstance(value,datetime):
            row[key] = (value+timedelta(hours=8)).strftime('%Y-%m-%d %H:%M:%S')
    return row


def search(filters, offset, limit):
    where = [shop_scope().condition('i.shop_id')]
    params = []
    for field in ('shop_id','severity','module'):
        if filters.get(field) is not None:
            where.append('i.'+field+'=%s')
            params.append(filters[field])
    for op, key in [('>=','start'),('<','end')]:
        if filters.get(key):
            where.append('i.last_seen'+op+'%s')
            params.append(filters[key])
    term = filters.get('q','')
    if term:
        where.append("""(LOCATE(%s,i.title) OR LOCATE(%s,i.code) OR CAST(i.id AS CHAR)=%s OR EXISTS
            (SELECT 1 FROM system_incident_occurrences x WHERE x.incident_id=i.id
             AND LOCATE(%s,CAST(x.context_json AS CHAR CHARACTER SET utf8mb4))))""")
        params.extend([term]*4)
    sql = ' FROM system_incidents i WHERE '+' AND '.join(where)
    today = (datetime.utcnow()+timedelta(hours=8)).replace(hour=0,minute=0,second=0,microsecond=0)-timedelta(hours=8)
    with transaction() as cur:
        cur.execute("""SELECT COUNT(*) total,COUNT(IF(i.state='open',1,NULL)) opened,
            COUNT(IF(i.state='working',1,NULL)) working,
            COUNT(IF(i.state='resolved',1,NULL)) resolved,COUNT(IF(i.state='ignored',1,NULL)) ignored,
            COUNT(IF(i.state IN ('open','working') AND i.severity='critical',1,NULL)) critical,
            COUNT(IF(i.first_seen>=%s,1,NULL)) today,
            COUNT(IF(i.state='resolved' AND i.closed_at>=%s,1,NULL)) solved"""+sql,[today,today,*params])
        stats = cur.fetchone()
        state = filters['state']
        if state=='active':
            where.append("i.state IN ('open','working')")
            total = stats['opened']+stats['working']
        elif state=='all':
            total = stats['total']
        else:
            where.append('i.state=%s')
            params.append(state)
            total = stats['opened' if state=='open' else state]
        cur.execute('SELECT '+FIELDS+SOURCE+'WHERE '+' AND '.join(where)+"""
            ORDER BY i.last_seen DESC,i.id DESC LIMIT %s OFFSET %s""",[*params,limit,offset])
        rows = [display(r) for r in cur.fetchall()]
        cur.execute('SELECT DISTINCT module FROM system_incidents WHERE '+shop_scope().condition('shop_id')+' ORDER BY module')
        modules = [r['module'] for r in cur.fetchall()]
        cur.execute('SELECT s.id,s.shop_name FROM amazon_shops s WHERE '+shop_scope().condition('s.id')+' ORDER BY s.id')
        return dict(stats=stats,total=total,rows=rows,modules=modules,shops=list(cur.fetchall()))


def detail(iid, offset, limit, log_offset):
    with transaction() as cur:
        cur.execute('SELECT '+FIELDS+SOURCE+'WHERE i.id=%s AND '+shop_scope().condition('i.shop_id'),(iid,))
        item = cur.fetchone()
        if not item:
            return None
        cur.execute("""SELECT id,first_seen,last_seen,hits,active,context_json
            FROM system_incident_occurrences WHERE incident_id=%s
            ORDER BY active DESC,last_seen DESC,id DESC LIMIT %s OFFSET %s""",(iid,limit,offset))
        occurrences = []
        for row in cur.fetchall():
            row['context'] = json.loads(row.pop('context_json'))
            occurrences.append(display(row))
        cur.execute('SELECT COUNT(*) n FROM system_incident_actions WHERE incident_id=%s',(iid,))
        count = cur.fetchone()['n']
        cur.execute("""SELECT a.id,a.created_at,a.from_state,a.to_state,a.actor_id,a.note,
            COALESCE(NULLIF(u.nickname,''),u.username) actor FROM system_incident_actions a
            LEFT JOIN users u ON u.id=a.actor_id WHERE a.incident_id=%s
            ORDER BY a.id DESC LIMIT 10 OFFSET %s""",(iid,log_offset))
        return dict(item=display(item),occurrences=occurrences,action_count=count,
                    actions=[display(r) for r in cur.fetchall()])
