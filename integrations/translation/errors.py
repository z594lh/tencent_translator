"""翻译请求、配额和退避共用的错误类型。"""



class TranslationError(ValueError):
    def __init__(self, message, status=400, provider_code=None, retry_after=None):
        super().__init__(message)
        self.status = status
        self.provider_code = provider_code
        self.retry_after = retry_after
        self.request_sent = False
