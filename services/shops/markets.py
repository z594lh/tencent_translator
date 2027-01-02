"""店铺、Listing 与账本共用站点标识和已有的时区币种配置。"""
import json
import os
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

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
REGION_BY_MARKETPLACE = {key: region for region, group in _STORES.items() for key in group}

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


def sales_url(marketplace_id, asin):
    domain = MARKETPLACE_DOMAINS.get(marketplace_id)
    return f"https://{domain}/dp/{asin}" if domain and asin else None


def overrides():
    return json.loads(os.getenv('SHOP_FINANCE_MARKETS') or '{}')


def accounting(market, extra):
    conf = extra.get(market) or MARKETS.get(market)
    if not conf:
        return None
    try:
        zone, currency = conf
        zone = ZoneInfo(zone)
        if isinstance(currency, str) and len(currency) == 3 and currency.isupper():
            return zone, currency
    except (ValueError, TypeError, ZoneInfoNotFoundError):
        pass
    return None


def options():
    extra = overrides()
    return [dict(id=market, region=region, accounting_ready=bool(accounting(market, extra)))
            for market, region in REGION_BY_MARKETPLACE.items()]
