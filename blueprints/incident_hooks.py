"""同时记录抛出的服务异常与路由自行返回的 5xx。只使用静态 endpoint。"""
from flask import g, got_request_exception, request
from services.incident_center import report


def install(app):
    def capture(sender, exception, **kwargs):
        g.incident_exception = exception

    got_request_exception.connect(capture, app, weak=False)

    @app.after_request
    def observe(response):
        if response.status_code >= 500 and not getattr(g, 'incident_observed', False):
            g.incident_observed = True
            endpoint = request.endpoint or 'unknown'
            error = getattr(g, 'incident_exception', None)
            report('http', 'http_' + str(response.status_code), '接口异常 · ' + endpoint,
                   endpoint=endpoint, method=request.method, status=response.status_code, error=error,
                   feature=(endpoint,request.method,type(error).__name__))
        return response
