"""筛选后的模型用量明细，禁止带出对话、图片及凭证。"""
from io import BytesIO
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill
from .reports import entries

SCENES={'personal':'个人讨论','proposal':'生成方案','daily':'每日托管','summary':'记忆摘要','guidance':'托管指导','declaration':'商品申报'}
FIELDS={'at':'北京时间','id':'流水','actor':'发起人','session':'会话','scene':'场景','provider':'供应商','model':'模型',
        'slot':'凭证别名','state':'状态','task':'任务','round':'轮次','input':'总输入','cached':'缓存读取',
        'ordinary':'普通输入','write':'缓存写入','output':'输出','currency':'币种','amount':'预估费用',
        'saving':'缓存净节省','version':'原费率版本','estimated_version':'补算版本','reason':'未计价原因',
        'elapsed':'耗时毫秒','request':'供应商请求编号','band':'计费时段'}


def workbook(params):
    book=Workbook()
    sheet=book.active
    sheet.title='请求明细'
    sheet.append(list(FIELDS.values()))
    for cell in sheet[1]:
        cell.font=Font(color='FFFFFF',bold=True)
        cell.fill=PatternFill('solid',fgColor='254272')
        sheet.column_dimensions[cell.column_letter].width=26 if cell.column in (1,2,7,22,24) else 16
    for index,row in enumerate(entries(params),start=2):
        row['scene']=SCENES.get(row['scene'],row['scene'])
        sheet.append([row.get(k) for k in FIELDS])
        for column in range(1,len(FIELDS)+1):
            cell=sheet.cell(index,column)
            if isinstance(cell.value,str):
                cell.data_type='s'
            if cell.column in (18,19):
                cell.number_format='0.00##########'
    sheet.freeze_panes='B2'
    sheet.auto_filter.ref=sheet.dimensions
    buf=BytesIO()
    book.save(buf)
    return buf.getvalue()
