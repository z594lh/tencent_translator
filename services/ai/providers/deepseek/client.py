"""仅由供应商适配器创建的客户端。"""
from ..credentials import value
from . import PROVIDER
from openai import OpenAI


def get_deepseek_api_key():
    api_key = value(PROVIDER)
    if not api_key:
        raise ValueError("未找到 DEEPSEEK_API_KEY 环境变量，请在 .env 文件中设置")
    return api_key


def get_deepseek_client():
    return OpenAI(api_key=get_deepseek_api_key(),base_url="https://api.deepseek.com")
