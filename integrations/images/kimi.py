"""图片服务客户端初始化。"""
import os
from dotenv import load_dotenv
from openai import OpenAI


def get_kimi_client():
    """
    初始化 Kimi (Moonshot) 客户端

    返回:
        OpenAI: 配置好的 OpenAI 客户端实例（用于调用 Moonshot API）
    """
    load_dotenv(override=True)

    api_key = os.environ.get("MOONSHOT_API_KEY")
    if not api_key:
        raise ValueError("未找到 MOONSHOT_API_KEY 环境变量，请在 .env 文件中设置")

    return OpenAI(
        api_key=api_key,
        base_url="https://api.moonshot.cn/v1",
    )
