"""按变更的实际作用层级匹配 SKU。集合仅判断成员关系，每个事件至多输出一次。"""
from collections import defaultdict
from datetime import datetime, timezone

from . import repository


def key(value):
    return '' if value in (None, '', 0, '0') else str(value)


class Membership:
    def __init__(self):
        self.members = defaultdict(set)
        self.names = {}

    def record(self, row):
        cid, gid, ad = (key(row[k]) for k in ('campaign_id', 'ad_group_id', 'ad_id'))
        day, sku = row.get('report_date'), row['sku']
        if not sku or not cid:
            return
        self.names[day, cid] = row.get('campaign_name') or row.get('name') or cid
        self.members[day, cid, '', ''].add(sku)
        if gid:
            self.members[day, cid, gid, ''].add(sku)
            if ad:
                self.members[day, cid, gid, ad].add(sku)

    def match(self, row, sku, day):
        cid, gid, entity = (key(row[k]) for k in ('campaign_id', 'ad_group_id', 'entity_id'))
        kind = row['entity_type']
        if kind == 'AD' and row.get('saved_sku'):
            return ('direct', False) if row['saved_sku'] == sku else None
        if not cid:
            return None
        if kind == 'CAMPAIGN':
            if entity and entity != cid:
                return None
            gid = ''
        elif kind == 'AD_GROUP':
            if gid and entity and gid != entity:
                return None
            gid = gid or entity
        if not gid and kind not in ('CAMPAIGN', 'NEGATIVE_KEYWORD', 'NEGATIVE_PRODUCT_TARGETING'):
            return None
        if kind == 'AD':
            # 单件商品的状态变动绝不能按组或活动传播。
            if not entity:
                return None
            direct = self.members.get((day, cid, gid, entity)) or self.members.get((None, cid, gid, entity))
            return ('direct', False) if direct == {sku} else None
        daily = self.members.get((day, cid, gid, ''), set())
        current = self.members.get((None, cid, gid, ''), set())
        if sku in daily:
            return 'report', len(daily) > 1
        if sku in current:
            return 'current', len(current) > 1 or bool(daily)
        return None


def related(cur, store, profile, sku, start, end, lo, hi):
    links = Membership()
    for row in repository.products(cur, store, profile, sku):
        links.record(row)
    current_campaigns = {cid for (_, cid, gid, _ad) in links.members if not gid}
    for row in repository.reports(cur, store, sku, start, end, current_campaigns):
        links.record(row)
    campaigns = {cid for (_, cid, gid, ad), members in links.members.items() if not gid and sku in members}
    for row in repository.changes(cur, store, profile, campaigns, sku, lo, hi):
        day = datetime.fromtimestamp(row['event_time_ms'] // 1000, timezone.utc).astimezone(store.zone).date()
        relation = links.match(row, sku, day)
        if relation:
            cid = key(row['campaign_id'])
            row.update(day=str(day), evidence=relation[0], shared=relation[1],
                       campaign=links.names.get((day, cid)) or links.names.get((None, cid)) or cid)
            yield row
