"""网页、AI、定时任务统一按店铺创建客户端，写操作保留原有留痕。"""
from integrations.amazon.sp_api import AmazonSpApiClient
from integrations.amazon.ads import AmazonAdsApiClient
from services.shops.credentials import authorization


def get_sp_api_client(shop_id: int) -> AmazonSpApiClient:
    from services.listings.history import instrument

    shop, credentials = authorization(shop_id, "sp")
    client = AmazonSpApiClient(
        **credentials, marketplace_id=shop["marketplace_id"],
        region=shop["region"], seller_id=shop["seller_id"],
    )
    client.credential_group_id = shop["credential_group_id"]
    return instrument(client, shop)


def get_ads_api_client(shop_id: int) -> AmazonAdsApiClient:
    from services.advertising.history.audit import instrument

    shop, credentials = authorization(shop_id, "ads")
    client = AmazonAdsApiClient(
        **credentials, profile_id=shop["ads_profile_id"], region=shop["region"],
    )
    client.credential_group_id = shop["credential_group_id"]
    client.marketplace_id = shop.get("marketplace_id")
    return instrument(client, shop)
