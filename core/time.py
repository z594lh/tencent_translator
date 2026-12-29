"""日期格式和站点自然日边界。来源平台的特殊时间约定由其业务模块处理。"""
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo
from .validation import DomainError


def parse_date(value):
    """校验严格YYYY-MM-DD字符串并返回date。

    不接受时间部分或非标准日期；非法输入抛出400业务异常。"""
    try:
        result = date.fromisoformat(str(value))
        if result.isoformat() != value:
            raise ValueError()
        return result
    except (ValueError, TypeError):
        raise DomainError('日期必须为 YYYY-MM-DD') from None


def utc_now():
    """返回当前UTC时间，移除tzinfo以适配MySQL DATETIME。

    返回值仍表示UTC，不是服务器本地时间。"""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def day_bounds(day, tz):
    """将业务日day和IANA时区tz转换为UTC起止时间元组。

    区间为[start,end)，分别按两天本地零点转换，因此适应夏令时23/25小时日。
    返回无tzinfo的UTC datetime，不读写数据库。"""
    zone = ZoneInfo(tz)
    start = datetime.combine(day, time.min, zone).astimezone(timezone.utc).replace(tzinfo=None)
    end = datetime.combine(day + timedelta(days=1), time.min, zone).astimezone(timezone.utc).replace(tzinfo=None)
    return start, end


def local_timestamp():
    return datetime.now().strftime('%Y-%m-%d %H:%M:%S')
