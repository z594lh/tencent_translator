"""广告全量同步，供定时任务和全店手动操作调用。"""
import time
from services.incident_center.business import ads_result, sync_result
from services.shops.clients import get_ads_api_client
from services.shops.repository import get_all_active_shops
from services.advertising.sync import service


def sync_shop_entities(shop_id):
    """同步指定店铺的全部广告实体到本地表

    返回: {shop_id, campaigns, ad_groups, product_ads, keywords, targets,
            neg_keywords, neg_targets, error}
    """
    result = {
        "shop_id": shop_id,
        "campaigns": 0, "ad_groups": 0, "product_ads": 0,
        "keywords": 0, "targets": 0,
        "neg_keywords": 0, "neg_targets": 0,
        "error": None,
    }
    try:
        client = get_ads_api_client(shop_id)
    except Exception as e:
        sync_result('ads','client','广告账户初始化失败',shop_id,True,error=e)
        result["error"] = str(e)
        return result

    try:
        ctx = service.normalize({'shop_id': shop_id})
        ctx['profile_id'] = client.profile_id
        datasets = service.fetch_snapshot(client, ctx, scheduled=True)
        result.update(service.save_snapshot(ctx, datasets, scheduled=True))
        sync_result('ads','client','广告账户初始化失败',shop_id,False)
        ads_result(client,shop_id,'entities','广告实体同步失败',bool(result.get('error')))
    except Exception as exc:
        ads_result(client,shop_id,'entities','广告实体同步失败',True,error=exc)
        result["error"] = "广告实体同步失败，已回滚本批数据，请稍后重试"

    return result


def sync_all_shops():
    """同步所有启用店铺的广告实体"""
    shops = get_all_active_shops()
    results = []
    for shop in shops:
        sid = shop["id"]
        name = shop.get("shop_name", f"Shop#{sid}")
        print(f"[EntitySync] 同步店铺 {name} (id={sid}) ...")
        t0 = time.time()
        r = sync_shop_entities(sid)
        elapsed = time.time() - t0
        total = (r["campaigns"] + r["ad_groups"] + r["product_ads"] +
                 r["keywords"] + r["targets"] + r["neg_keywords"] + r["neg_targets"])
        if r["error"]:
            print(f"  [EntitySync] FAIL: {r['error']}")
        else:
            print(f"  [EntitySync] OK: {total} 实体 (campaigns={r['campaigns']}, "
                  f"ad_groups={r['ad_groups']}, products={r['product_ads']}, "
                  f"keywords={r['keywords']}, targets={r['targets']}, "
                  f"neg_kw={r['neg_keywords']}, neg_tg={r['neg_targets']}) "
                   f"耗时 {elapsed:.1f}s")
        results.append(r)
    return results
