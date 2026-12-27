"""结算报告只用于核对，绝不作为另一份收入来源。"""
import csv
import io
import re
from collections import defaultdict

from .accounts import accounts, utc
from .ledger import money


def shared_batches(cur, account):
    """同一卖家的多个站点如共用结算批次，不能把整批金额分给任一单站。"""
    peers = tuple(a.scope for _,_,a in accounts(cur) if a and a.scope != account.scope
                  and (a.seller,a.region) == (account.seller,account.region))
    if not peers:
        return set(),set()
    cur.execute("""SELECT DISTINCT scope_id,group_id,settlement_id FROM amazon_finance_events
        WHERE scope_id IN %s AND group_id IS NOT NULL""",(peers+(account.scope,),))
    local,other = (set(),set()),(set(),set())
    for row in cur.fetchall():
        groups,docs = local if row['scope_id']==account.scope else other
        groups.add(row['group_id'])
        if row['settlement_id']:
            docs.add(row['settlement_id'])
    return local[0] & other[0],local[1] & other[1]


def ownership(cur, account):
    shared_groups,shared_docs = shared_batches(cur,account)
    cur.execute("""SELECT DISTINCT group_id,settlement_id,currency FROM amazon_finance_events
        WHERE scope_id=%s AND group_id IS NOT NULL""",(account.scope,))
    groups,settlements = defaultdict(set),defaultdict(set)
    for row in cur.fetchall():
        if row['group_id'] in shared_groups or row['settlement_id'] in shared_docs:
            continue
        groups[row['group_id']].add(row['currency'])
        if row['settlement_id']:
            settlements[row['settlement_id']].add(row['currency'])
    return groups,settlements


def save_groups(cur,account,rows,now):
    owners,_ = ownership(cur,account)
    items = {}
    opened = defaultdict(list)
    for row in rows:
        key = row['FinancialEventGroupId']
        obj = row.get('OriginalTotal') or {}
        code = obj.get('CurrencyCode')
        if key not in owners:
            continue
        if not code or owners[key] != {code}:
            raise ValueError('事件组币种不匹配')
        converted = row.get('ConvertedTotal') or {}
        opening = row.get('BeginningBalance') or {}
        amount = money(obj['CurrencyAmount'])
        state = row['ProcessingStatus']
        if state not in ('Open','Closed') or opening.get('CurrencyCode',code)!=code:
            raise ValueError('事件组状态或期初币种未知')
        items[key] = (account.scope,key,state,utc(row['FinancialEventGroupStart']),
            utc(row.get('FinancialEventGroupEnd')),code,amount,opening.get('CurrencyAmount'),
            row.get('FundTransferStatus'),utc(row.get('FundTransferDate')),converted.get('CurrencyAmount'),
            converted.get('CurrencyCode'),now)
    if items:
        cur.execute('DELETE FROM amazon_financial_event_groups WHERE scope_id=%s AND group_id IN %s',
                    (account.scope,tuple(items)))
        cur.executemany("""INSERT INTO amazon_financial_event_groups
           (scope_id,group_id,state,started,ended,currency,amount,opening,transfer_status,transferred,
            converted,converted_currency,checked_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            list(items.values()))
    for row in items.values():
        if row[2]=='Open':
            opened[row[5]].append(row[6])
    for code,amounts in opened.items():
        cur.execute("""INSERT INTO amazon_balance_snapshots
          (scope_id,currency,business_day,observed_at,amount,group_count) VALUES (%s,%s,%s,%s,%s,%s)
          ON DUPLICATE KEY UPDATE observed_at=VALUES(observed_at),amount=VALUES(amount),group_count=VALUES(group_count)""",
          (account.scope,code,account.local(now).date(),now,sum(amounts),len(amounts)))
    return len(items),len(set(owners)-set(items))


def number(value):
    # 报告金额允许本地小数点，拒绝有歧义的分组格式。
    value = value.strip()
    if not re.fullmatch(r'[+-]?\d+(?:[.,]\d+)?',value):
        raise ValueError('报告金额格式异常')
    return money(value.replace(',','.'))


def report_lines(account,owners,report_id,document):
    reader = csv.DictReader(io.StringIO(document),delimiter='\t')
    header = next(reader)
    key = header['settlement-id']
    code = header['currency']
    if key not in owners:
        return []
    if owners[key] != {code} or not code or header.get('amount'):
        raise ValueError('报告归属或表头金额不一致')
    lines = [(account.scope,key,0,report_id,code,number(header['total-amount']),'结算总额',None,None)]
    for i,row in enumerate(reader,1):
        if row['settlement-id']!=key or row.get('currency') not in ('',None,code):
            raise ValueError('报告中存在不同结算批次或币种')
        description = ' · '.join(row[k] for k in ('transaction-type','amount-type','amount-description') if row[k])
        lines.append((account.scope,key,i,report_id,code,number(row['amount']),description,row.get('order-id'),row.get('sku')))
    return lines


def save_report(cur,lines):
    cur.execute('DELETE FROM amazon_settlement_items WHERE scope_id=%s AND settlement_id=%s',lines[0][:2])
    cur.executemany("""INSERT INTO amazon_settlement_items
        (scope_id,settlement_id,line_no,report_id,currency,amount,description,order_id,sku)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",lines)
