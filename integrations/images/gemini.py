"""Gemini 代理配置与翻译请求。"""
import os
from dotenv import load_dotenv
from google import genai
from google.genai import types
import base64


def setup_proxy_from_env():
    """从 .env 文件中读取代理配置，有则设置，无则清除"""
    proxy_http = os.getenv("HTTP_PROXY")
    proxy_https = os.getenv("HTTPS_PROXY")

    if proxy_http:
        os.environ['http_proxy'] = proxy_http
        os.environ['HTTP_PROXY'] = proxy_http
    else:
        # 如果 .env 没写，确保不使用系统可能残留的代理设置
        os.environ.pop('http_proxy', None)
        os.environ.pop('HTTP_PROXY', None)

    if proxy_https:
        os.environ['https_proxy'] = proxy_https
        os.environ['HTTPS_PROXY'] = proxy_https
    else:
        os.environ.pop('https_proxy', None)
        os.environ.pop('HTTPS_PROXY', None)


def generate_ai_response(contents: str) -> str:
    """
    使用 Google GenAI 生成 AI 回答
    
    参数:
        contents (str): 用户输入的内容（可以是中文）

    返回:
        str: 模型生成的回答文本
    """
    # 加载环境变量（先加载，防止 Client 初始化时找不到 API KEY）
    load_dotenv(override=True)

    # 设置代理
    setup_proxy_from_env()

    # 初始化客户端
    client = genai.Client()

    try:
        response = client.models.generate_content(
            model="gemini-2.5-flash",
            contents=contents
        )
        return response.text
    except Exception as e:
        return f"发生错误：{e}"


def generate_ai_img_response(image_base64: str, prompt_text: str) -> str:
    """
    使用指定的图片和提示文本，通过 AI 模型生成相应的回答文本。
    
    参数:
        image_base64 (str): 用户输入的图片base64编码字符串。
        prompt_text (str): 提供给AI模型的提示文本，用于描述或请求特定的输出。
    
    返回:
        str: 根据提供的图片和提示文本，由AI模型生成的回答文本。
    """
    # 加载环境变量（先加载，防止 Client 初始化时找不到 API KEY）
    load_dotenv(override=True)

    # 设置代理
    setup_proxy_from_env()

    # 初始化客户端
    client = genai.Client()
    image_bytes = base64.b64decode(image_base64)

    try:
        # 调用模型
        response = client.models.generate_content(
                model='gemini-2.5-flash',
                contents=[
                    types.Part.from_bytes(
                        data=image_bytes,
                        mime_type='image/jpeg',  # 确保和图片实际类型一致，如 image/png
                    ),
                    types.Part.from_text(text=prompt_text)  # 添加你的文本提示
                ]
            )

        return response.text
    except Exception as e:
        return f"发生错误：{e}"
