"""图片服务客户端初始化。"""
import os
from dotenv import load_dotenv
from volcenginesdkarkruntime import Ark


def get_doubao_client():
    """初始化豆包 (火山引擎 Ark) 客户端"""
    load_dotenv(override=True)

    api_key = os.environ.get("ARK_API_KEY")
    if not api_key:
        raise ValueError("未找到 ARK_API_KEY 环境变量，请在 .env 文件中设置")

    return Ark(
        base_url="https://ark.cn-beijing.volces.com/api/v3",
        api_key=api_key,
    )
