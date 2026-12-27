"""仅导出当前店铺筛选范围，字符串不允许作为 Excel 公式执行。"""
from io import BytesIO

from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE

from .queries import lines,summary,financial_section


def workbook(cur,p,args):
    book = Workbook(write_only=True)

    def sheet(title,labels):
        tab = book.create_sheet(title)
        tab.freeze_panes = 'A2'
        for i in range(len(labels)):
            tab.column_dimensions[chr(65+i)].width = 23
        tab.append(labels)
        def append(*values):
            row = []
            for v in values:
                if isinstance(v,str):
                    cell = WriteOnlyCell(tab,value=ILLEGAL_CHARACTERS_RE.sub('',v))
                    cell.data_type = 's'
                    row.append(cell)
                else:
                    row.append(v)
            tab.append(row)
        return append

    data = lines(cur,p,args,export=True)
    overview = summary(cur,p)
    put = sheet('期间总览',['店铺','站点','币种','开始日期','结束日期','站点时区'])
    put(p.account.name,p.account.market,p.currency,args['start'],args['end'],p.account.zone.key)
    put('订单口径',overview['basis_label'],'按原交易日期，含待释放' if p.by_transaction else '按释放入账日期')
    put('核算范围','不含提现、补缴、商品成本、头程或其他平台外费用')
    if p.by_transaction:
        put('月份','收益','服务收费和费用','其他','净收入')
        for m in overview['months']:
            put(m['name'],m['earnings'],m['fees'],m['other'],m['net'])
        put('期间合计',*(overview['sections'][k] for k in ('earnings','fees','other')),overview['net'])
        if overview.get('untyped'):
            put('账户类型未知，未计入笔数',overview['untyped'])
    put('期间分类','正向入账','负向入账','净额')
    for row in overview['categories']:
        put(row['name'],row['income'],row['expenses'],row['net'])
    put('平台净收入',overview['income'],overview['expenses'],overview['net'])
    put('释放关联待核对笔数',overview['unmatched'])
    put('待核对明细行数',overview['counts'].get('unknown',0))
    put('全部订单成功划拨',overview['paid'])
    if overview['shared']:
        put('跨站核对',overview['progress']['ownership']['issue'])
    put('同步进度','覆盖起点','覆盖终点','最后更新','异常提示')
    for key,label in [('history','原表初始化'),('events','平台流水'),('groups','结算组'),('reports','结算报告')]:
        state = overview['progress'].get(key,{})
        put(label,*(state[k].isoformat() if state.get(k) else None for k in ('covered_from','covered_to','updated_at')),
            state.get('issue') or ('尚未同步' if not state.get('updated_at') else None))
    put('当前流水筛选',args.get('bucket','booked'),args.get('category'),args.get('q'),args.get('direction'))
    put = sheet('筛选流水',['站点时间','口径','费用项目','金额','币种','订单号','SKU / ASIN','结算编号','交易号','行号','状态','原始类型','拆分路径','账户类型','概览分类'])
    labels = dict(booked='计入净收入',pending='待释放',linked='关联记录（不计入）',unknown='待核对',cash='资金往来')
    sections = dict(earnings='收益',fees='服务收费和费用',other='其他')
    for row in data['items']:
        put(row['posted_at'].isoformat(),labels[row['bucket']],row['category'],row['amount'],p.currency,
            row['order_id'],row['products'],row['settlement_id'],row['transaction_id'],row['line_no'],
            row['status'],row['kind'],row['item_path'],row['account_type'],
            sections[financial_section(row['item_path'])] if row['bucket']=='booked' and p.by_transaction else None)
    put = sheet('结算与提现（全部订单）',['结算编号','周期开始','周期结束','划拨发起','划拨状态','官方金额','账本核对额','报告总额','报告行合计','差额'])
    for r in overview['groups']:
        put(r['settlement_id'],*(r[k].isoformat() if r[k] else None for k in ('started','ended','transferred')),
            r['transfer_status'],r['amount'],r['expected'],r['report'],r['lines'],r['difference'])
    stream = BytesIO()
    book.save(stream)
    stream.seek(0)
    return stream
