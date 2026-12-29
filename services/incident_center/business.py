"""把业务结果转为安全事件。业务代码负责判断检查是否完整，异常中心不执行任何业务。"""
from core.database import transaction
from . import check, isolated, report, _connect


@isolated
def sync_result(module, stage, title, shop_id, failed, *, error=None, market='', scope='',
                level='warning', ref=None, **context):
    batch = ('sync',stage,ref)
    items = [dict(code=stage,stage=stage,title=title,level=level,ref=ref or stage,error=error,**context)] if failed else []
    check(module,batch,items,shop_id=shop_id,market=market,scope=scope)


@isolated
def ads_result(client, shop_id, stage, title, failed, *, day=None, kind=None, error=None):
    """不同广告账户、不同报表类型不可互相恢复。"""
    scope = tuple(getattr(client, key, None) for key in ('credential_group_id','region','profile_id'))
    sync_result('ads',stage,title,shop_id,failed,error=error,day=day,source=kind,
                market=getattr(client,'marketplace_id',None),scope=scope,ref=(day,kind))


@isolated
def ads_reports(client, stage, result):
    """仅检查已明确成功或失败的类型，未下载、跳过、等待中都不能视作恢复。"""
    title = '广告报告申请异常' if stage == 'create' else '广告报告下载异常'
    failed = {entry['type'] for entry in result['errors']}
    completed = result.get('created',[]) or result.get('downloaded',[])
    for kind in sorted(failed.union(completed)):
        ads_result(client,result['shop_id'],stage,title,kind in failed,day=result['date'],kind=kind)


@isolated
def report_day(shop_id, day, observation):
    """仅在日报与 SKU 核对且提交完成后，对同一店铺、账户、日期复核异常。"""
    account = observation['account']
    findings = []
    for line, result, item_id in observation['results']:
        reasons = result['reason_codes']
        evidence = result['evidence']
        if 'report_financial_price_fallback' in reasons:
            code = reasons[0]
            title = '发货成交价待核实'
        elif result['line_amount'] is None:
            code, title = 'price_missing', '缺少成交价，未计入销售额'
        elif 'report_order_price_fallback' in reasons:
            code, title = 'order_price_invalid', '订单金额异常，已使用报价暂估'
        elif 'report_sync_gap_estimate' in reasons or 'report_catalog_estimate' in reasons:
            code, title = 'quote_gap', '报价同步存在缺口，已暂估'
        else:
            continue
        adjustment = evidence.get('adjustment')
        if code == 'unknown_promotion_adjustment':
            title = '未识别的商品优惠'
        findings.append(dict(code=code, title=title, feature=adjustment, adjustment=adjustment,
            ref=(line['amazon_order_id'],item_id,line['seller_sku'],evidence.get('transaction_id'),
                 evidence.get('item_index')), day=day, transaction_id=evidence.get('transaction_id'),
            order_id=line['amazon_order_id'], sku=line['seller_sku'], asin=line['asin'],
            reason=code, source=result['source'] if result['line_amount'] is not None else 'missing',
            status=result['status'], qty=result['quantity'], amount=result['line_amount'],
            item_price=evidence.get('order_amount'), discount=evidence.get('order_discount'),
            currency=result['currency'], level='info' if code=='quote_gap' else 'warning'))
    warnings = observation['pricing_warnings']
    if observation['refunds'].get(None):
        findings.append(dict(code='refund_unassigned',title='退款已计入店铺，尚未归属 SKU',
                             day=day,amount=warnings['unassigned_refund'],currency=account.currency))
    if not observation['ads_ready']:
        findings.append(dict(code='ads_pending',title='经营日报广告资料尚未齐全',day=day,level='info'))
    check('reports',str(day),findings,shop_id=shop_id,market=account.market,scope=account.scope)


@isolated
def ai_failure(task, reason, *, error=None):
    # 私人会话不记录提问、答案、对话编号、模型返回及账户信息。
    kind = task.get('task_type')
    module = 'ai_operations' if kind == 'daily' else 'ai_action' if kind == 'execute' else 'ai'
    shop, market, asin = task.get('shop_id'), '', None
    if task.get('managed_id'):
        with transaction(connect=_connect) as cur:
            cur.execute('SELECT shop_id, marketplace_id, asin FROM ai_operation_managed_asins WHERE id=%s',
                        (task['managed_id'],))
            managed = cur.fetchone()
            if managed and (not shop or str(shop)==str(managed['shop_id'])):
                shop, market, asin = managed['shop_id'], managed['marketplace_id'], managed['asin']
    report(module,'task_failure','AI 任务未完整完成',shop_id=shop,market=market,job_id=task.get('id'),
           ref=task.get('id') or task.get('managed_id'),managed_id=task.get('managed_id'),
           feature=(kind,reason),stage=kind,reason=reason,error=error,asin=asin,
           level='critical' if reason=='unknown' or kind=='execute' else 'warning')
