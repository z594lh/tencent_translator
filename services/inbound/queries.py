"""发货管理只读查询。所有入口先限定店铺。"""
from services.permissions.shop_scope import current as shop_scope
from collections import defaultdict
from core.database import get_db_connection


def page(cur, source, fields, where, args, order, filters):
    number = max(1, int(filters.get('page') or 1))
    size = max(1, min(500, int(filters.get('page_size') or 20)))
    clause = ' FROM ' + source + ' WHERE ' + ' AND '.join(where)
    cur.execute('SELECT COUNT(*) total' + clause, args)
    total = cur.fetchone()['total']
    cur.execute('SELECT ' + fields + clause + ' ORDER BY ' + order + ' LIMIT %s OFFSET %s',
                [*args, size, (number - 1) * size])
    return dict(list=cur.fetchall(), total=total, page=number, page_size=size)


def attach_skus(cur, rows, plans=False):
    if not rows:
        return
    key = 'inbound_plan_id' if plans else 'shipment_id'
    view = 'v_inbound_plan_skus' if plans else 'v_inbound_shipment_skus'
    # 不同店铺可能有同号计划或货件，查询与挂接都按组合键隔离。
    pairs = tuple((r['shop_id'], r[key]) for r in rows)
    cur.execute(f"SELECT * FROM {view} WHERE (shop_id,{key}) IN %s ORDER BY sku", (pairs,))
    grouped = defaultdict(list)
    for item in cur.fetchall():
        grouped[item["shop_id"], item[key]].append(item)
    for row in rows:
        row['skus'] = grouped[row["shop_id"], row[key]]


def search(cur, shop, filters, mode):
    plans = mode == 'plans'
    records = mode == 'skus'
    where, args = (['t.shop_id=%s'], [shop]) if shop is not None else (['a.status=1',shop_scope().condition('t.shop_id')], [])
    if plans:
        source = 'amazon_inbound_plans t'
        fields = """t.*,(SELECT COUNT(*) FROM amazon_inbound_shipments s
            WHERE s.shop_id=t.shop_id AND s.inbound_plan_id=t.inbound_plan_id) shipment_count"""
        order = 't.created_at DESC,t.inbound_plan_id'
        columns = ['t.name', 't.inbound_plan_id']
    else:
        source, fields = 'v_inbound_shipment_summary t', 't.*'
        order = 't.plan_created_at DESC,t.inbound_plan_id,t.shipment_id'
        columns = ['t.inbound_plan_id','t.shipment_id','t.shipment_confirmation_id','t.amazon_reference_id',
                   't.destination_warehouse_id','t.shipment_name','t.plan_name']
        if records:
            source += ' JOIN v_inbound_shipment_skus k ON k.shop_id=t.shop_id AND k.shipment_id=t.shipment_id'
            fields += ',k.sku,k.asin,k.name_cn,k.allocated_quantity sku_allocated,k.packed_quantity sku_packed'
            order += ',k.sku'
        for key in ('inbound_plan_id','shipment_confirmation_id','amazon_reference_id','destination_warehouse_id','shipment_name'):
            value = (filters.get(key) or '').strip()
            if value:
                where.append(f'LOCATE(LOWER(%s),LOWER(t.{key}))>0')
                args.append(value)
    if shop is None:
        if not plans:
            source += ' JOIN amazon_inbound_plans p ON p.shop_id=t.shop_id AND p.inbound_plan_id=t.inbound_plan_id'
            fields += ',p.marketplace_id'
        plan = 't' if plans else 'p'
        source += f' JOIN amazon_shops a ON a.id=t.shop_id AND BINARY a.marketplace_id={plan}.marketplace_id'
        fields += ',a.shop_name'
        order += ',t.shop_id'
    if filters.get('status'):
        where.append('t.status=%s' if plans else 't.shipment_status=%s')
        args.append(filters['status'])
    word = (filters.get('keyword') or '').strip()
    if word:
        parts = []
        if not records:
            parts += [f'LOCATE(LOWER(%s),LOWER({col}))>0' for col in columns]
            key = 'inbound_plan_id' if plans else 'shipment_id'
            view = 'v_inbound_plan_skus' if plans else 'v_inbound_shipment_skus'
            parts.append(f"""EXISTS (SELECT 1 FROM amazon_inbound_boxes b WHERE b.shop_id=t.shop_id
                          AND b.{key}=t.{key} AND LOCATE(LOWER(%s),LOWER(b.box_id))>0)""")
            if plans:
                parts.append("""EXISTS (SELECT 1 FROM amazon_inbound_shipments s WHERE s.shop_id=t.shop_id
                    AND s.inbound_plan_id=t.inbound_plan_id AND LOCATE(LOWER(%s),
                    LOWER(CONCAT_WS(' ',s.shipment_confirmation_id,s.shipment_id,s.name,s.amazon_reference_id)))>0)""")
        match = "LOCATE(LOWER(%s),LOWER(CONCAT_WS(' ',k.sku,k.asin,k.name_cn)))>0"
        parts.append(match if records else f"EXISTS (SELECT 1 FROM {view} k WHERE k.shop_id=t.shop_id AND k.{key}=t.{key} AND {match})")
        where.append('(' + ' OR '.join(parts) + ')')
        args.extend([word] * len(parts))
    result = page(cur, source, fields, where, args, order, filters)
    if not records:
        attach_skus(cur, result['list'], plans)
    return result


def detail(cur, shop, key, plan=False):
    if plan:
        cur.execute("""SELECT p.*,a.shop_name FROM amazon_inbound_plans p LEFT JOIN amazon_shops a
                       ON a.id=p.shop_id WHERE p.shop_id=%s AND p.inbound_plan_id=%s""", (shop, key))
    else:
        cur.execute('SELECT * FROM amazon_inbound_shipments WHERE shop_id=%s AND shipment_id=%s', (shop, key))
    row = cur.fetchone()
    if not row:
        raise ValueError('店铺下未找到该记录')
    attach_skus(cur, [row], plan)
    if plan:
        cur.execute("""SELECT * FROM v_inbound_shipment_summary WHERE shop_id=%s AND inbound_plan_id=%s
                       ORDER BY destination_warehouse_id,shipment_id""", (shop, key))
        row['shipments'] = cur.fetchall()
        for shipment in row['shipments']:
            shipment.update(shop_name=row['shop_name'], marketplace_id=row['marketplace_id'])
        attach_skus(cur, row['shipments'])
    return row


def boxes(cur, shop, filters):
    number = filters.get('shipment_id')
    sid = filters.get('internal_shipment_id')
    if not number and not sid:
        raise ValueError('请指定货件')
    result = page(cur, 'amazon_inbound_boxes b JOIN amazon_inbound_shipments s USING(shop_id,shipment_id)',
                  'b.*,s.sync_time', ['b.shop_id=%s', 's.shipment_id=%s' if sid else 's.shipment_confirmation_id=%s'],
                  [shop, sid or number], 'b.box_id,b.id', filters)
    rows = result['list']
    if rows:
        slots = ','.join(['%s'] * len(rows))
        cur.execute(f"""
            SELECT i.box_row_id,i.sku msku,i.asin,i.fnsku,i.quantity,i.expiration,i.lot_code manufacturingLotCode,
                   i.label_owner labelOwner,i.prep_owner prepOwner,COALESCE(NULLIF(p.product_name,''),p.declare_name_cn) sku_name_cn
            FROM amazon_inbound_box_items i LEFT JOIN product_sales p ON p.shop_id=%s AND BINARY p.seller_sku=BINARY i.sku AND (i.asin IS NULL OR BINARY p.asin=BINARY i.asin)
            WHERE i.box_row_id IN ({slots}) ORDER BY i.id
        """, [shop, *[r['id'] for r in rows]])
        items = defaultdict(list)
        for item in cur.fetchall():
            items[item.pop('box_row_id')].append(item)
        for row in rows:
            row['items'] = items[row['id']]
    return result


def shipment_plan(cur, shop, shipment_id):
    cur.execute('SELECT inbound_plan_id FROM amazon_inbound_shipments WHERE shop_id=%s AND shipment_id=%s',
                (shop, shipment_id))
    row = cur.fetchone()
    if not row:
        raise ValueError('该店铺未找到指定货件')
    return row['inbound_plan_id']


def get_fba_warehouses_from_db(marketplace_id=None):
    """
    查询 FBA 仓库列表
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            if marketplace_id:
                sql = """
                    SELECT warehouse_id, marketplace_id, sync_time
                    FROM fba_warehouses
                    WHERE marketplace_id = %s
                    ORDER BY warehouse_id
                """
                cursor.execute(sql, (marketplace_id,))
            else:
                sql = """
                    SELECT warehouse_id, marketplace_id, sync_time
                    FROM fba_warehouses
                    ORDER BY warehouse_id
                """
                cursor.execute(sql)
            return cursor.fetchall()
    finally:
        conn.close()
