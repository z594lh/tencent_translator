"""对外安全的业务异常和基础参数校验。"""


class DomainError(Exception):
    """可安全返回HTTP调用方的业务异常，携带message与status。

    与SQL/系统异常区分，响应包装只直接展示这类明确业务提示。
    """
    def __init__(self, message, status=400):
        """创建可安全返回前端的业务异常。

        message为业务提示，status为HTTP状态码，默认400；不承载敏感SQL或凭证。"""
        super().__init__(message)
        self.status = status


def positive_id(value, name):
    """把value校验为正整数ID并返回int。

    name用于错误提示；拒绝布尔值、非整数表示及零/负数，不访问数据库。"""
    if isinstance(value, bool):
        raise DomainError(f'{name} 必须是正整数')
    try:
        result = int(str(value))
    except (ValueError, TypeError):
        raise DomainError(f'{name} 必须是正整数') from None
    if result <= 0:
        raise DomainError(f'{name} 必须是正整数')
    return result
