"""管理动作只涉及异常状态，不重新调用原业务。"""
from datetime import datetime, timedelta
from core.database import transaction
from services.permissions.shop_scope import current as shop_scope
from core.exceptions import STATES, LEVELS
from . import queries, repository


def page(params, key='page'):
    value = int(params.get(key,1))
    if not 1 <= value <= 1000000:
        raise ValueError
    return value


def search(params):
    filters = dict(q=params.get('q','').strip()[:80],state=params.get('state','active'))
    if filters['state'] not in (*STATES,'all','active'):
        raise ValueError
    if params.get('severity'):
        if params['severity'] not in LEVELS:
            raise ValueError
        filters['severity'] = params['severity']
    if params.get('module'):
        filters['module'] = params['module'][:48]
    if params.get('shop_id'):
        filters['shop_id'] = int(params['shop_id'])
    for key in ('start','end'):
        if params.get(key):
            filters[key] = datetime.strptime(params[key],'%Y-%m-%d') + timedelta(hours=16 if key=='end' else -8)
    if filters.get('start') and filters.get('end') and filters['start']>=filters['end']:
        raise ValueError
    limit = int(params.get('size',20))
    if limit not in (10,20,50,100):
        raise ValueError
    return queries.search(filters,(page(params)-1)*limit,limit)


def change(iid, body, actor):
    if not isinstance(body,dict):
        raise ValueError
    state,version,note = body.get('state'),body.get('version'),body.get('note','')
    if state not in STATES or type(version)!=int or not isinstance(note,str) or len(note)>300:
        raise ValueError
    with transaction(write=True) as cur:
        cur.execute('SELECT id,state,version FROM system_incidents WHERE id=%s AND '+shop_scope().condition('shop_id')+' FOR UPDATE',(iid,))
        row = cur.fetchone()
        if not row:
            return 404
        if version!=row['version'] or state==row['state']:
            return 409
        repository.transition(cur,row,state,note.strip(),actor)
    return 200
