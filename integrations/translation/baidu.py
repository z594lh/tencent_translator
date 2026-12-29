"""百度翻译请求、签名和响应校验，配额由业务层提供。"""
import hashlib
import re
import secrets
import threading
import time
from html import escape
import requests
from integrations.translation.errors import TranslationError


TEXT_URL = 'https://fanyi-api.baidu.com/api/trans/vip/translate'


IMAGE_URL = 'https://fanyi-api.baidu.com/api/trans/sdk/picture'


def provider_error(code):
    """仅返回固定说明，不回传上游error_msg、签名、请求或原文。"""
    messages = {
        '52001':'百度翻译请求超时，请稍后重试', '52002':'百度翻译服务暂不可用',
        '52003':'百度翻译未授权，请核对APPID和对应服务是否开通',
        '52010':'百度图片翻译设备授权容量不足', '54000':'百度翻译参数校验失败',
        '54001':'百度翻译签名校验失败，请联系管理员核对密钥',
        '54003':'百度翻译调用频率受限，请稍后重试',
        '54004':'百度翻译账户余额或可用额度不足，请核对控制台',
        '54005':'百度长文本翻译过于频繁，请稍后重试',
        '58000':'百度翻译IP校验失败，请联系管理员', '58001':'百度翻译不支持当前语种方向',
        '58002':'百度翻译服务已关闭，请核对控制台', '58003':'百度翻译IP被限制，请核对控制台',
        '90107':'百度翻译账号认证尚未通过或生效',
        '69001':'百度图片翻译图片数据有误', '69002':'百度图片识别超时，请稍后重试',
        '69003':'百度图片内容识别失败', '69004':'图片中没有识别到可翻译的文字',
        '69005':'百度图片翻译图片超过4MB', '69006':'百度图片翻译图片尺寸不符合要求',
        '69007':'百度图片翻译只支持PNG/JPEG图片', '69008':'百度图片翻译设备参数校验失败',
    }
    safe_code = code if re.fullmatch(r'\d{1,8}', code) else None
    status = 429 if code in ('54003','54005') else 400 if code in ('58001','69001','69003','69004','69005','69006','69007') else 502
    return TranslationError(messages.get(code, '百度翻译返回异常，请联系管理员核对服务'), status,
                            safe_code, 3 if code == '54005' else 1 if status == 429 else None)


class BaiduTranslator:
    def __init__(self, appid, appkey, account_request):
        self._account_request = account_request
        self.appid = appid
        self._appkey = appkey
        self._lock = threading.Lock()
        self._next_request = 0.0

    def _sign(self, text):
        return hashlib.md5(text.encode('utf-8')).hexdigest()

    def _request(self, url, data, files=None):
        with self._account_request(self.appid, len(data.get('q', ''))):
            try:
                return self._send(url, data, files)
            except TranslationError as exc:
                exc.request_sent = True
                raise

    def _send(self, url, data, files=None):
        # 单进程有界串行且至少间隔1秒；多worker总QPS仍由百度账户限制。
        if not self._lock.acquire(timeout=0.1):
            raise TranslationError('翻译服务正忙，请稍后重试', 429, retry_after=1)
        response = None
        try:
            wait = self._next_request - time.monotonic()
            if wait > 3:
                raise TranslationError('翻译服务正在冷却，请稍后重试', 429, retry_after=3)
            if wait > 0:
                time.sleep(wait)
            self._next_request = time.monotonic() + 1.05
            try:
                # 认证参数放请求体，不写URL；拒绝重定向，避免签名/原文被转发。
                response = requests.post(url, data=data, files=files, timeout=(5, 20), allow_redirects=False)
                if response.status_code == 429:
                    self._next_request = time.monotonic() + 3
                    raise TranslationError('百度翻译调用频率受限，请稍后重试', 429, retry_after=3)
                if response.status_code != 200:
                    raise TranslationError('百度翻译HTTP响应异常，请稍后重试', 502)
                result = response.json()
            except requests.Timeout:
                raise TranslationError('百度翻译请求超时，未自动重试', 504) from None
            except (requests.RequestException, ValueError) as exc:
                if isinstance(exc, TranslationError):
                    raise
                raise TranslationError('百度翻译连接或响应异常，未自动重试', 502) from None
            if not isinstance(result, dict):
                raise TranslationError('百度翻译返回格式无效', 502)
            code = str(result.get('error_code', '0'))
            if code not in ('0', '52000'):
                error = provider_error(code)
                if error.retry_after:
                    self._next_request = time.monotonic() + error.retry_after
                raise error
            return result
        finally:
            if response is not None:
                response.close()
            self._lock.release()

    def translate_lines(self, lines, source, target):
        """百度明确支持换行分段；校验返回原文及数量，不能错配到其他关键词。"""
        query = '\n'.join(lines)
        salt = secrets.token_hex(16)
        result = self._request(TEXT_URL, {'appid':self.appid, 'q':query, 'from':source,
            'to':target, 'salt':salt, 'sign':self._sign(self.appid + query + salt + self._appkey)})
        rows = result.get('trans_result')
        if not isinstance(rows, list) or len(rows) != len(lines) or any(
                not isinstance(row, dict) or row.get('src') != original or
                not isinstance(row.get('dst'), str) or not row['dst'].strip()
                for row, original in zip(rows, lines)):
            error = TranslationError('百度翻译分段结果不完整或原文不对应，未使用错位译文', 502)
            error.request_sent = True
            error.batch_mismatch = True
            raise error
        return [row['dst'] for row in rows]

    def translate_image(self, image, source, target, mime, extension):
        salt = secrets.token_hex(16)
        image_md5 = hashlib.md5(image).hexdigest()
        data = {'appid':self.appid, 'from':source, 'to':target, 'salt':salt,
                'cuid':'APICUID', 'mac':'mac', 'version':'3', 'paste':'0'}
        data['sign'] = self._sign(self.appid + image_md5 + salt + data['cuid'] + data['mac'] + self._appkey)
        result = self._request(IMAGE_URL, data, {'image':('upload.'+extension, image, mime)})
        payload = result.get('data')
        rows = payload.get('content') if isinstance(payload, dict) else None
        if not isinstance(rows, list) or not rows or any(not isinstance(row, dict) or
                not isinstance(row.get('src'), str) or not isinstance(row.get('dst'), str) for row in rows):
            raise TranslationError('百度图片翻译未返回可用文字', 502)
        # 旧页面以HTML显示图片译文，原文/译文均转义，不能执行图片中的脚本。
        originals = '<br/>'.join('- '+escape(row['src']) for row in rows)
        translated = '<br/>'.join('- '+escape(row['dst']) for row in rows)
        return '原文：<br/>'+originals+'<br/><br/>译文：<br/>'+translated
