"""站点时间、币种和账户边界。配置不依赖绩效或广告开关。"""
import hashlib
import os
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from collections import Counter

MARKETS = {
    'ATVPDKIKX0DER': ('America/Los_Angeles', 'USD'),
    'A2EUQ1WTGCTBG2': ('America/Los_Angeles', 'CAD'),
    'A1AM78C64UM0Y8': ('America/Mexico_City', 'MXN'),
    'A2Q3Y263D00KWC': ('America/Sao_Paulo', 'BRL'),
    'A1F83G8C2ARO7P': ('Europe/London', 'GBP'),
    'A1PA6795UKMFR9': ('Europe/Berlin', 'EUR'),
    'A13V1IB3VIYZZH': ('Europe/Paris', 'EUR'),
    'A1RKKUPIHCS9HS': ('Europe/Madrid', 'EUR'),
    'APJ6JRA9NG5V4': ('Europe/Rome', 'EUR'),
    'A1VC38T7YXB528': ('Asia/Tokyo', 'JPY'),
    'A39IBJ37TRP1C6': ('Australia/Sydney', 'AUD'),
}


@dataclass(frozen=True)
class Account:
    id: int
    name: str
    seller: str
    market: str
    region: str
    credential: int
    scope: str
    zone: ZoneInfo
    currency: str

    def local(self, dt):
        return dt.replace(tzinfo=timezone.utc).astimezone(self.zone) if dt else None


def accounts(cur):
    cur.execute("""SELECT id, shop_name, seller_id, marketplace_id, region, credential_group_id
        FROM amazon_shops WHERE status=1 ORDER BY is_default DESC,id""")
    extra = json.loads(os.getenv('SHOP_FINANCE_MARKETS') or '{}')
    rows = cur.fetchall()
    duplicates = Counter((r['seller_id'],r['marketplace_id']) for r in rows)
    for row in rows:
        market = row['marketplace_id']
        conf = extra.get(market) or MARKETS.get(market)
        if (not conf or not row['seller_id'] or not row['credential_group_id']
                or row['region'] not in ('na','eu','fe') or duplicates[row['seller_id'],market]>1):
            yield row['id'], row['shop_name'], None
            continue
        try:
            zone, currency = conf
            zone = ZoneInfo(zone)
            if not isinstance(currency,str) or len(currency)!=3 or not currency.isupper():
                raise ValueError()
        except (ValueError,TypeError,ZoneInfoNotFoundError):
            yield row['id'], row['shop_name'], None
            continue
        identity = [row[k] for k in ('id','seller_id','marketplace_id','region','credential_group_id')]
        scope = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
        yield row['id'], row['shop_name'], Account(row['id'],row['shop_name'],row['seller_id'],
            market,row['region'],row['credential_group_id'],scope,zone,currency)


def utc(value):
    if not value:
        return None
    dt = datetime.fromisoformat(value.replace('Z','+00:00'))
    if not dt.tzinfo:
        raise ValueError('缺少时区')
    return dt.astimezone(timezone.utc).replace(tzinfo=None, microsecond=0)
