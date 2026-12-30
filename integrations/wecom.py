import os

import requests
from dotenv import load_dotenv

_project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(_project_root, ".env"), override=True)

WEBHOOK_URL = os.getenv("WECOM_WEBHOOK_URL", "")


def send_text(content: str, mentioned_list: list = None, mentioned_mobile_list: list = None) -> bool:
    """
    发送文本消息到企业微信群。

    :param content: 文本内容，最长2048字节
    :param mentioned_list: 要@的成员userid列表，@all表示所有人
    :param mentioned_mobile_list: 要@的成员手机号列表
    :return: 是否发送成功
    """
    body = {
        "msgtype": "text",
        "text": {
            "content": content
        }
    }
    if mentioned_list:
        body["text"]["mentioned_list"] = mentioned_list
    if mentioned_mobile_list:
        body["text"]["mentioned_mobile_list"] = mentioned_mobile_list

    return _send(body)


def send_markdown(content: str) -> bool:
    return _send({"msgtype": "markdown", "markdown": {"content": content}})


def _send(body: dict) -> bool:
    """仅确认企业微信成功回执，日志不包含机器人地址、消息或原始响应。"""
    if not WEBHOOK_URL:
        print("企业微信机器人未配置，跳过通知")
        return False
    try:
        resp = requests.post(WEBHOOK_URL, json=body, timeout=10)
        resp.raise_for_status()
        code = resp.json().get("errcode")
        if type(code) is int:
            if code == 0:
                return True
            print(f"企业微信通知发送失败，错误码 {code}")
        else:
            print("企业微信通知缺少有效回执")
    except Exception as exc:
        print(f"企业微信通知异常 {type(exc).__name__}")
    return False
