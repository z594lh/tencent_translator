"""广告报告申请、下载和入库调度。"""
from services.business_reports.calendar import closed_day
from services.incident_center.business import ads_reports, ads_result
from services.advertising.reports import provenance
from services.advertising.reports.repository import _cache_get_expired, _report_cache_get, _report_cache_set, _cache_set_insert_flag, _cache_delete, _cache_get_pending, _write_report_result, _maybe_insert_rebuild_task


# Amazon Ads API v3 每种报告类型支持的列不同（根据 API 返回的 Allowed values 验证）：
#   spCampaigns:        全归因窗口 (7d/14d/30d)
#   spAdvertisedProduct: 7d/30d (无 14d)，含 adGroup 级别数据
#   spTargeting:        仅 7d，列名：keyword/matchType/targeting
#   spSearchTerm:       仅 7d，列名：keyword/matchType/searchTerm
_SYNC_REPORT_TYPES = {
    "spCampaigns": {
        "name": "SP Campaigns",
        "groupBy": ["campaign"],
        "columns": (
            "date campaignId campaignName campaignStatus "
            "impressions clicks cost "
            "purchases7d purchases14d purchases30d "
            "sales7d sales14d sales30d"
        ).split(),
    },
    "spAdvertisedProduct": {
        "name": "SP AdvertisedProduct",
        "groupBy": ["advertiser"],
        "columns": (
            "date campaignId campaignName adGroupId adGroupName "
            "advertisedAsin advertisedSku "
            "impressions clicks cost "
            "purchases7d purchases30d "
            "sales7d sales30d"
        ).split(),
    },
    "spTargeting": {
        "name": "SP Targeting",
        "groupBy": ["targeting"],
        "columns": (
            "date campaignId campaignName adGroupId adGroupName "
            "keywordId keyword keywordType matchType "
            "targeting "
            "impressions clicks cost "
            "purchases7d sales7d "
            "topOfSearchImpressionShare"
        ).split(),
    },
    "spSearchTerm": {
        "name": "SP SearchTerm",
        "groupBy": ["searchTerm"],
        "columns": (
            "date campaignId campaignName adGroupId adGroupName "
            "keywordId keyword keywordType matchType searchTerm "
            "impressions clicks cost "
            "purchases7d sales7d"
        ).split(),
    },
    "spCampaignsPlacement": {
        "name": "SP Campaigns Placement",
        "groupBy": ["adGroup", "campaignPlacement"],
        "columns": (
            "date campaignId campaignName campaignStatus "
            "placementClassification "
            "impressions clicks cost "
            "purchases7d purchases14d purchases30d "
            "sales7d sales14d sales30d "
            "topOfSearchImpressionShare"
        ).split(),
        "_reportTypeId": "spCampaigns",
    },
}


def _make_client(shop_id):
    """根据 shop_id 初始化 Ads API 客户端（读库凭证）"""
    from services.shops.clients import get_ads_api_client as _get_ac
    return _get_ac(shop_id)


def _build_report_body(cfg, report_type_key, start_date, end_date):
    """构建报告请求体"""
    api_report_type = cfg.get("_reportTypeId", report_type_key)
    return {
        "name": f"Daily sync {cfg['name']}",
        "startDate": start_date, "endDate": end_date,
        "configuration": {
            "adProduct": "SPONSORED_PRODUCTS",
            "groupBy": cfg["groupBy"],
            "columns": cfg["columns"],
            "reportTypeId": api_report_type,
            "timeUnit": "DAILY",
            "format": "GZIP_JSON",
        },
    }


def _fetch_report(client, report_type_cfg, report_type_key, start_date, end_date, shop_id=None):
    """获取报告（串行模式，保留兼容）"""
    date_str = start_date

    # 检查缓存
    if shop_id:
        cached = _report_cache_get(shop_id, report_type_key, date_str)
        if cached:
            cached_id = cached["report_id"]
            print(f"[Ads Sync] → {report_type_key} date={date_str} 缓存命中 reportId={cached_id[:20]}... "
                  f"status={cached['status']}")
            try:
                status = client._get_report_status(cached_id)
                state = (status.get("status") or "").upper()
                if state == "COMPLETED":
                    url = status.get("url")
                    if url:
                        print(f"[Ads Sync] → {report_type_key} 缓存报告已完成，直接下载")
                        rows = client._download_report_content(url)
                        _report_cache_set(shop_id, report_type_key, date_str, cached_id, "COMPLETED")
                        return rows
                    else:
                        print(f"[Ads Sync] → {report_type_key} 缓存已完成但 URL 过期，重新创建")
                elif state in ("PENDING", "PROCESSING"):
                    print(f"[Ads Sync] → {report_type_key} 缓存报告仍在 {state}，轮询等待...")
                    url = client._poll_report_completion(cached_id, max_wait=600)
                    rows = client._download_report_content(url)
                    _report_cache_set(shop_id, report_type_key, date_str, cached_id, "COMPLETED")
                    return rows
                else:
                    print(f"[Ads Sync] → {report_type_key} 缓存已失效 ({state})，重新创建")
            except Exception as e:
                print(f"[Ads Sync] → {report_type_key} 缓存查询失败: {e}，重新创建")

    # 创建 + 轮询 + 下载
    body = _build_report_body(report_type_cfg, report_type_key, start_date, end_date)
    print(f"[Ads Sync] → 创建 {report_type_key} 报告, date={date_str}, "
          f"groupBy={report_type_cfg['groupBy']}, columns={len(report_type_cfg['columns'])}列")
    new_id = client._create_async_report(body)
    if shop_id:
        _report_cache_set(shop_id, report_type_key, date_str, new_id, "PENDING")
        print(f"[Ads Sync] → {report_type_key} 新报告 reportId={new_id[:20]}... 已缓存")

    url = client._poll_report_completion(new_id, max_wait=600)
    rows = client._download_report_content(url)
    if shop_id:
        _report_cache_set(shop_id, report_type_key, date_str, new_id, "COMPLETED")
    return rows


def _sync_one_type(client, shop_id, report_type_key, cfg, date_str):
    """同步单个报告类型（串行模式，保留兼容）"""
    try:
        rows = _fetch_report(client, cfg, report_type_key, date_str, date_str, shop_id=shop_id)
        return _write_report_result(shop_id, report_type_key, cfg, date_str, "", rows)
    except Exception as e:
        print(f"[Ads Sync] shop={shop_id} {report_type_key} FAIL: {e}")
        return {"report_type": report_type_key, "rows": 0, "inserted": 0, "updated": 0, "error": str(e)}


def create_ads_reports(shop_id, date_str=None, force_refresh=False):
    """仅创建报告 + 缓存 report_id，不等完成（不含下载）"""
    date_str = date_str or str(closed_day())
    client = _make_client(shop_id)
    result = {"shop_id": shop_id, "date": date_str, "created": [], "skipped": [], "errors": []}

    for key, cfg in _SYNC_REPORT_TYPES.items():
        cached = _report_cache_get(shop_id, key, date_str)
        if cached and not force_refresh:
            status = (cached.get("status") or "").upper()
            if status in ("COMPLETED", "PENDING"):
                result["skipped"].append(key)
                continue
            if status in ("EXPIRED", "FAILED"):
                _cache_delete(shop_id, key, date_str)

        body = _build_report_body(cfg, key, date_str, date_str)
        try:
            new_id = client._create_async_report(body)
            _report_cache_set(shop_id, key, date_str, new_id, "PENDING")
            result["created"].append(key)
            print(f"[Ads Create] -> {key} reportId={new_id[:20]}...")
        except Exception as e:
            result["errors"].append({"type": key, "error": str(e)})
            print(f"[Ads Create] -> {key} FAIL: {e}")

    print(f"[Ads Create] {date_str}: created={len(result['created'])} skipped={len(result['skipped'])} errors={len(result['errors'])}")
    ads_reports(client,'create',result)
    return result


def download_ads_reports(shop_id, date_str=None, force_refresh=False):
    """下载已完成报告 + 写入 raw_reports"""
    date_str = date_str or str(closed_day())
    client = _make_client(shop_id)
    result = {"shop_id": shop_id, "date": date_str, "downloaded": [], "pending": [], "errors": [], "total_rows": 0}

    cached_rows = _cache_get_pending(shop_id, date_str, include_inserted=force_refresh)
    if not cached_rows:
        print(f"[Ads Download] {date_str}: no pending reports")
        return result

    try:
        source_context = provenance.context(shop_id, client)
    except provenance.EvidenceError as error:
        result['errors'].append({'type': 'account_identity', 'error': str(error)})
        ads_result(client,shop_id,'identity','广告报告账户不一致',True,error=error,day=date_str)
        return result

    if source_context and source_context.get('account_state') == 'verified':
        ads_result(client,shop_id,'identity','广告报告账户不一致',False,day=date_str)

    for row in cached_rows:
        key = row['report_type']
        report_id = row['report_id']
        cfg = _SYNC_REPORT_TYPES.get(key)
        if not cfg:
            continue

        try:
            status = client._get_report_status(report_id)
            state = (status.get("status") or "").upper()

            if state == "COMPLETED":
                url = status.get("url")
                if url:
                    source_metadata = provenance.metadata(status, report_id, cfg, key, date_str) if source_context else None
                    print(f"[Ads Download] -> {key} COMPLETED, downloading...")
                    rows = client._download_report_content(url)
                    evidence = {'context': source_context, 'metadata': source_metadata} if source_context else None
                    r = _write_report_result(shop_id, key, cfg, date_str, report_id, rows, force_refresh=force_refresh, evidence=evidence)
                    if not r["error"]:
                        result["downloaded"].append(key)
                        result["total_rows"] += r["rows"]
                        _maybe_insert_rebuild_task(shop_id, date_str)
                    else:
                        result['errors'].append({'type': key, 'error': r['error']})

            elif state in ("PENDING", "PROCESSING"):
                result["pending"].append(key)

            elif state in ("FAILURE", "CANCELLED"):
                print(f"[Ads Download] -> {key} {state}")
                _cache_set_insert_flag(shop_id, key, date_str, 2, report_id=report_id)
                result["errors"].append({"type": key, "error": f"Report {state}"})

        except Exception as e:
            hint = provenance.failure_hint(e)
            print(f"[Ads Download] -> {key} ERROR: {hint}")
            result["errors"].append({"type": key, "error": hint})

    print(f"[Ads Download] {date_str}: downloaded={len(result['downloaded'])} pending={len(result['pending'])} errors={len(result['errors'])}")
    ads_reports(client,'download',result)
    return result


def run_ads_sync(shop_id, date_str=None, force_refresh=False):
    """全流程同步（供 API 路由使用）：创建 + 下载一次"""
    date_str = date_str or str(closed_day())
    create_ads_reports(shop_id, date_str, force_refresh=force_refresh)
    return download_ads_reports(shop_id, date_str, force_refresh=force_refresh)


def retry_expired(sid, *, reuse_client=False):
    """下载阶段复用客户端，创建阶段仅在发现过期报告时取凭证。"""
    client = _make_client(sid) if reuse_client else None
    expired = _cache_get_expired(sid)
    for e in expired:
        rt = e['report_type']
        rd = str(e['report_date'])
        print(f"  [{rt}] {rd} EXPIRED, recreating...")
        cfg = _SYNC_REPORT_TYPES.get(rt)
        if cfg:
            _cache_delete(sid, rt, rd)
            body = _build_report_body(cfg, rt, rd, rd)
            current = client
            try:
                if current is None:
                    current = _make_client(sid)
                new_id = current._create_async_report(body)
                _report_cache_set(sid, rt, rd, new_id, "PENDING")
                ads_result(current,sid,'recreate','过期广告报告重新申请失败',False,day=rd,kind=rt)
                print(f"    -> recreated {new_id[:20]}...")
            except Exception as ex:
                ads_result(current,sid,'recreate','过期广告报告重新申请失败',True,error=ex,day=rd,kind=rt)
                print(f"    -> FAIL: {type(ex).__name__}")

