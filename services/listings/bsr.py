"""Listing 排名读取与按站点整理。"""
import json
from core.database import get_db_connection


# Amazon Store Identifiers。商品链接与排名采集必须使用同一站点。
# https://developer-docs.amazon/sp-api/docs/store-identifiers
_STORES = {
    "na": {"ATVPDKIKX0DER":"com", "A2EUQ1WTGCTBG2":"ca", "A1AM78C64UM0Y8":"com.mx",
           "A2Q3Y263D00KWC":"com.br"},
    "eu": {"A1F83G8C2ARO7P":"co.uk", "A1PA6795UKMFR9":"de", "A1RKKUPIHCS9HS":"es",
           "APJ6JRA9NG5V4":"it", "A13V1IB3VIYZZH":"fr", "A1C3SOZRARQ6R3":"pl",
           "A2NODRKZP88ZB9":"se", "A28R8C7NBKEWEA":"ie", "AMEN7PMS3EDWL":"com.be",
           "A1805IZSGTT6HS":"nl", "AE08WJ6YKNBMC":"co.za", "ARBP9OOSHTCHU":"eg",
           "A33AVAJ2PDY3EV":"com.tr", "A17E79C6D8DWNP":"sa", "A2VIGQ35RCS4UG":"ae",
           "A21TJRUUN4KGV":"in"},
    "fe": {"A1VC38T7YXB528":"co.jp", "A19VAU5U5O7RUS":"sg", "A39IBJ37TRP1C6":"com.au"},
}
MARKETPLACE_DOMAINS = {key: 'www.amazon.' + suffix for group in _STORES.values() for key, suffix in group.items()}
_REGION_BY_MARKETPLACE = {key: region for region, group in _STORES.items() for key in group}


def _get_sales_domain(marketplace_id):
    return MARKETPLACE_DOMAINS.get(marketplace_id)


def _parse_sub_category(rec):
    """从单条 BSR 记录的 bsr_categories_json 解析细分子类目（第二个节点）
    返回 (sub_rank, sub_category)，无子类目时返回 (None, None)"""
    sub_json = rec.get('bsr_categories_json')
    if sub_json:
        try:
            cats = json.loads(sub_json)
            if isinstance(cats, list) and len(cats) >= 2:
                sub = cats[1]
                return sub.get('rank'), sub.get('category')
        except (json.JSONDecodeError, TypeError):
            pass
    return None, None


def _trend_rank(rec, use_sub):
    """取涨跌对比用的排名：use_sub 为 True 时优先子类目，缺失则 fallback 大类目"""
    if use_sub:
        sub_rank, _ = _parse_sub_category(rec)
        if sub_rank is not None:
            return sub_rank
    return rec['bsr_rank']


def attach_bsr_info(rows, cursor=None):
    """
    为 Listing 行列表附加 BSR 摘要字段（就地修改 rows 中的每个 dict）。
    供 listing 列表/详情接口复用。

    附加字段:
        bsr_rank           - 最新日期 BSR 排名（顶层大类目）
        bsr_category       - 最新日期 BSR 类目（顶层大类目）
        bsr_sub_rank       - 最新日期细分子类目 BSR 排名（可能为 None）
        bsr_sub_category   - 最新日期细分子类目名称（可能为 None）
        bsr_prev_rank      - 上一数据日涨跌对比基准排名（细分子类目优先，fallback 大类目）
        bsr_change_pct     - 相对上一数据日的变化百分比（按细分子类目；正数=名次上升，负数=下降）
        bsr_trend          - up/down/flat/new/none（按细分子类目）
    """
    if not rows:
        return rows

    pairs = sorted({(r['asin'].strip(), r['marketplace_id']) for r in rows
                    if r.get('asin') and r.get('marketplace_id')})
    records = []
    if cursor is None:
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                return attach_bsr_info(rows, cur)
        finally:
            conn.close()

    # MySQL 5.7 利用 asin + marketplace_id + record_date 索引，按页批量读取各自最后两个有效点。
    for start in range(0, len(pairs), 80):
        batch = pairs[start:start + 80]
        part = """(SELECT asin, marketplace_id, record_date, bsr_rank, bsr_category, bsr_categories_json
                   FROM asin_bsr_records WHERE asin=%s AND marketplace_id=%s
                   AND status='ok' AND bsr_rank IS NOT NULL ORDER BY record_date DESC LIMIT 2)"""
        cursor.execute(' UNION ALL '.join([part] * len(batch)), [v for pair in batch for v in pair])
        records.extend(cursor.fetchall())
    records.sort(key=lambda rec: rec['record_date'])

    by_asin = {}
    for rec in records:
        by_asin.setdefault(rec['asin'], []).append(rec)

    for r in rows:
        asin = (r.get('asin') or '').strip()
        r['bsr_rank'] = None
        r['bsr_category'] = None
        r['bsr_sub_rank'] = None
        r['bsr_sub_category'] = None
        r['bsr_prev_rank'] = None
        r['bsr_change_pct'] = None
        r['bsr_trend'] = 'none'
        if not asin:
            continue

        series = by_asin.get(asin)
        if not series:
            continue

        mp = (r.get('marketplace_id') or '').strip()
        mp_series = [s for s in series if (s['marketplace_id'] or '') == mp]
        if not mp_series:
            continue

        latest = mp_series[-1]
        r['bsr_rank'] = latest['bsr_rank']
        r['bsr_category'] = latest['bsr_category']

        # 细分子类目（bsr_categories_json 第二个节点）
        r['bsr_sub_rank'], r['bsr_sub_category'] = _parse_sub_category(latest)

        # 涨跌趋势按细分子类目计算（缺失时 fallback 大类目）
        if len(mp_series) >= 2:
            prev = mp_series[-2]
            use_sub = r['bsr_sub_rank'] is not None
            curr_rank = _trend_rank(latest, use_sub)
            prev_rank = _trend_rank(prev, use_sub)
            same_category = (r['bsr_sub_category'] == _parse_sub_category(prev)[1] if use_sub
                             else r['bsr_category'] == prev['bsr_category'])
            if prev_rank and same_category:
                r['bsr_prev_rank'] = prev_rank
                r['bsr_change_pct'] = round((prev_rank - curr_rank) / prev_rank * 100, 1)
                if curr_rank < prev_rank:
                    r['bsr_trend'] = 'up'
                elif curr_rank > prev_rank:
                    r['bsr_trend'] = 'down'
                else:
                    r['bsr_trend'] = 'flat'
        else:
            r['bsr_trend'] = 'new'

    return rows


def get_bsr_trend(asin, marketplace_id='ATVPDKIKX0DER', days=None):
    """
    查询单个 ASIN 的 BSR 历史趋势（按日期升序）。
    返回 dict:
        {
          'dates':    [YYYY-MM-DD, ...],              // 统一日期骨架（与记录对齐）
          'parent':   [{date, rank, category}, ...],  // 顶层大类目序列
          'sub':      [{date, rank, category}, ...],  // 细分子类目序列
          'categories': {'parent': ..., 'sub': ...}   // 两个类目名称
        }
    某天缺某一类目时，该序列对应 rank 为 null（前端跳过该点不连线）。
    """
    asin = (asin or '').strip().upper()
    if not asin:
        return {}

    sql = """
        SELECT record_date, bsr_rank, bsr_category, status, bsr_categories_json
        FROM asin_bsr_records
        WHERE asin = %s AND marketplace_id = %s
    """
    params = [asin, marketplace_id]
    if days:
        sql += " AND record_date >= DATE_SUB(CURDATE(), INTERVAL %s DAY)"
        params.append(int(days))
    sql += " ORDER BY record_date ASC"

    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(sql, params)
            rows = cursor.fetchall()
    finally:
        conn.close()

    dates = []
    parent_series = []
    sub_series = []
    parent_cat = None
    sub_cat = None

    for row in rows:
        if row['status'] != 'ok' or row['bsr_rank'] is None:
            continue
        d = row['record_date'].strftime('%Y-%m-%d')
        dates.append(d)

        # 顶层大类目
        parent_rank = row['bsr_rank']
        parent_cat = parent_cat or row['bsr_category']
        parent_series.append({
            'date': d,
            'rank': parent_rank,
            'category': row['bsr_category'],
        })

        # 细分子类目（bsr_categories_json 第二个节点）
        sub_rank, sub_cat_now = _parse_sub_category(row)
        sub_series.append({
            'date': d,
            'rank': sub_rank,
            'category': sub_cat_now,
        })
        if sub_rank is not None:
            sub_cat = sub_cat or sub_cat_now

    # 子类目缺某天时补 null，保持与大类目日期对齐
    full_sub = []
    for i, d in enumerate(dates):
        item = sub_series[i]
        if item['rank'] is None:
            full_sub.append({'date': d, 'rank': None, 'category': sub_cat})
        else:
            full_sub.append(item)

    return {
        'dates': dates,
        'parent': parent_series,
        'sub': full_sub,
        'categories': {'parent': parent_cat, 'sub': sub_cat},
    }
