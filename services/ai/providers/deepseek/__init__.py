"""DeepSeek 默认凭证由专用客户端读取，按北京时间区分费率。"""
from .rates import band, PEAK_HINT

PROVIDER='deepseek'
CURRENCY='CNY'
WRITE_KEYS=()
CLIENT_CREDENTIALS=True
