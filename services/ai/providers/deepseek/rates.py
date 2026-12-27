"""分时计价仅用于已启用高峰费率的版本。"""
from datetime import datetime

# 国务院办公厅公布的放假区间，周末调休上班仍按供应商周末空闲规则计算。
HOLIDAYS={
    2026:((101,103),(215,223),(404,406),(501,505),(619,621),(925,927),(1001,1007)),
    2027:((101,103),(205,213),(403,405),(501,505),(609,609),(915,915),(1001,1007)),
}
PEAK_HINT=('北京时间周一至周五 09:00–12:00、14:00–18:00 为高峰，周末及节假日全天按空闲计。'
           '已配置 '+ '、'.join(map(str,HOLIDAYS))+' 年放假日历。')


def band(at):
    """使用请求登记时间（北京时间），没有年度日历的高峰候选时段不猜价。"""
    if not at:
        return None
    local=datetime.fromisoformat(at)
    if local.weekday()>=5 or not (9<=local.hour<12 or 14<=local.hour<18):
        return '空闲'
    if local.year not in HOLIDAYS:
        return None
    day=local.month*100+local.day
    return '空闲' if any(a<=day<=b for a,b in HOLIDAYS[local.year]) else '高峰'
