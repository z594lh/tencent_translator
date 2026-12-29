"""按序列化字节计算工具返回页的完整记录上限。"""
from services.ai.core.codec import dumps


MAX_DATA_BYTES = 96000


def size(value):
    """计算实际UTF8序列化字节数，不把它冒充token用量。"""
    return len(dumps(value).encode('utf8'))


def fit(rows,budget):
    """二分选择能完整放入预算的前缀，避免1000对象逐条反复序列化。"""
    low,high=0,len(rows)
    while low<high:
        middle=(low+high+1)//2
        if size(rows[:middle])<=budget:low=middle
        else:high=middle-1
    return rows[:low]
