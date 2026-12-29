"""Web 访问日志，沿用原文件及格式。"""
import os
from datetime import datetime
from flask import request

LOG_DIR = 'log'


def log_request():
    print(f"[Request] {request.method} {request.path} - Content-Length: {request.content_length}", flush=True)


def log_response(response):
    ip = request.headers.get('X-Forwarded-For', request.access_route[0] if request.access_route else request.remote_addr)
    route = request.endpoint or 'N/A'
    method = request.method
    now = datetime.now()
    date_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%Y-%m-%d %H:%M:%S")

    # 按天生成日志文件名：log/access-2025-07-03.log
    log_file = os.path.join(LOG_DIR, f"access-{date_str}.log")

    user = getattr(request, 'current_user', None)
    username = user['username'] if user else '-'
    log_line = f"{time_str} - {ip} - {username} - {method} {route}\n"

    # 写入日志文件
    with open(log_file, 'a', encoding='utf-8') as f:
        f.write(log_line)

    return response
