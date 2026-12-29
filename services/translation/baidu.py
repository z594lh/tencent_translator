"""百度开放平台文本、分段批量、图片及HTML翻译；不自动重试或回退腾讯。"""
from integrations.translation.baidu import BaiduTranslator
import base64
import binascii
import io
import os
import re
from functools import lru_cache
from pathlib import Path

from bs4 import BeautifulSoup, Comment, NavigableString
from dotenv import load_dotenv

from integrations.translation.errors import TranslationError

BASE_DIR = Path(__file__).resolve().parents[2]
QUERY_BYTES = 5800
INPUT_BYTES = 60000
IMAGE_BYTES = 4 * 1024 * 1024
LANGUAGE_ALIASES = {'ja':'jp','ko':'kor','fr':'fra','es':'spa','ar':'ara','vi':'vie',
                    'ms':'may','sv':'swe','ro':'rom','sl':'slo','bg':'bul','et':'est',
                    'da':'dan','zh-cn':'zh','zh-tw':'cht'}


def language(value, target=False):
    if not isinstance(value, str):
        raise TranslationError('翻译语种必须为字符串')
    value = LANGUAGE_ALIASES.get(value.strip().lower(), value.strip().lower())
    if not re.fullmatch(r'[a-z]{2,12}', value) or (target and value == 'auto'):
        raise TranslationError('翻译语种无效，目标语种不能为自动检测')
    return value


def read_config():
    """只使用环境变量和项目根目录的 .env。"""
    load_dotenv(BASE_DIR / '.env', override=False)
    appid = os.getenv('BAIDU_TRANSLATE_APPID')
    appkey = os.getenv('BAIDU_TRANSLATE_APPKEY')
    if not appid or not appid.strip() or not appkey or not appkey.strip():
        raise TranslationError('百度翻译尚未配置，请设置APPID和密钥', 503)
    if appid.startswith('INPUT_') or appkey.startswith('INPUT_'):
        raise TranslationError('百度翻译仍是示例配置，请填写实际APPID和密钥', 503)
    return appid.strip(), appkey.strip()


@lru_cache(maxsize=4)
def _configured_client(appid, appkey):
    from services.translation.rate_limit import account_request
    return BaiduTranslator(appid, appkey, account_request)


def get_client():
    return _configured_client(*read_config())


def _chunks(text):
    """按UTF-8字节限制拆分，不在多字节字符内部截断。"""
    chunks, current, size = [], [], 0
    for char in text:
        length = len(char.encode('utf-8'))
        if size + length > QUERY_BYTES:
            chunks.append(''.join(current))
            current, size = [], 0
        current.append(char)
        size += length
    if current:
        chunks.append(''.join(current))
    return chunks


def translate_batch(texts, from_lang='auto', to_lang='zh', client=None):
    """有界批量、去重并保留空白与顺序；不存储成功或失败译文。"""
    if not isinstance(texts, list) or len(texts) > 100 or any(not isinstance(text, str) for text in texts):
        raise TranslationError('批量翻译须为不超过100项的字符串列表')
    try:
        size = sum(len(text.encode('utf-8')) for text in texts)
    except UnicodeError:
        raise TranslationError('待翻译文本含无效的Unicode字符') from None
    if size > INPUT_BYTES:
        raise TranslationError('本次待翻译文本总长度超过60000字节', 413)
    source, target = language(from_lang), language(to_lang, target=True)
    if source == target:
        return list(texts)
    plans, unique = [], {}
    for text in texts:
        plan = []
        for part in re.split(r'(\r\n|\r|\n)', text):
            for chunk in _chunks(part):
                core = chunk.strip()
                plan.append((chunk, core))
                if core:
                    unique.setdefault(core, None)
        plans.append(plan)
    if unique:
        actual_client = client if client is not None else get_client()
        group, size = [], 0
        for text in unique:
            length = len(text.encode('utf-8')) + (1 if group else 0)
            if group and size + length > QUERY_BYTES:
                unique.update(zip(group, actual_client.translate_lines(group, source, target)))
                group, size = [], 0
            group.append(text)
            size += len(text.encode('utf-8')) + (1 if len(group) > 1 else 0)
        if group:
            unique.update(zip(group, actual_client.translate_lines(group, source, target)))
    return [''.join(chunk if not core else chunk[:len(chunk)-len(chunk.lstrip())] + unique[core] +
                    chunk[len(chunk.rstrip()):] for chunk, core in plan) for plan in plans]


def translate(text, from_lang='auto', to_lang='zh', client=None):
    if not isinstance(text, str):
        raise TranslationError('待翻译内容必须为字符串')
    return translate_batch([text], from_lang, to_lang, client)[0]


def translate_image(image_data, from_lang='auto', to_lang='zh', client=None):
    from PIL import Image, UnidentifiedImageError
    source, target = language(from_lang), language(to_lang, target=True)
    if not isinstance(image_data, str) or not image_data or len(image_data) > (IMAGE_BYTES+2)//3*4+100:
        raise TranslationError('图片数据为空或超过4MB', 413)
    if image_data.startswith('data:'):
        image_data = image_data.split(',', 1)[-1]
    try:
        raw = base64.b64decode(image_data, validate=True)
    except (ValueError, binascii.Error):
        raise TranslationError('图片Base64数据无效') from None
    if not raw or len(raw) > IMAGE_BYTES:
        raise TranslationError('图片数据为空或超过4MB', 413)
    try:
        with Image.open(io.BytesIO(raw)) as image:
            width, height = image.size
            fmt = image.format
            if fmt not in ('PNG','JPEG'):
                raise TranslationError('百度图片翻译仅支持PNG/JPEG图片')
            if min(width,height) < 30 or max(width,height) > 4096 or max(width,height) > min(width,height)*3:
                raise TranslationError('图片短边至少30px，长边最多4096px，长宽比不得超过3:1')
            image.verify()
    except TranslationError:
        raise
    except (UnidentifiedImageError, OSError, ValueError, SyntaxError, Image.DecompressionBombError):
        raise TranslationError('图片数据无法识别或尺寸过大') from None
    actual_client = client if client is not None else get_client()
    return actual_client.translate_image(raw, source, target, 'image/png' if fmt=='PNG' else 'image/jpeg',
                                         'png' if fmt=='PNG' else 'jpg')


def translate_html_with_structure(html, client=None, source='en', target='ms'):
    if not isinstance(html, str):
        raise TranslationError('HTML内容必须为字符串')
    soup = BeautifulSoup(html, 'html.parser')
    nodes = [node for node in soup.find_all(string=True) if not isinstance(node, Comment) and node.strip()
             and not any(parent.name in ('script','style','noscript','template') for parent in node.parents)]
    translated = translate_batch([str(node) for node in nodes], source, target, client)
    for node, value in zip(nodes, translated):
        node.replace_with(NavigableString(value))
    return str(soup)
