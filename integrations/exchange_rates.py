"""从公开汇率服务读取报价。"""
import requests


def fetch_rate(from_currency, to_currency):
    url = f"https://open.er-api.com/v6/latest/{from_currency}"
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    data = resp.json()

    if data.get('result') != 'success':
        print(f"[ExchangeRate] API 返回非 success: {data}")
        return None

    rate = data.get('rates', {}).get(to_currency)
    if rate is None:
        print(f"[ExchangeRate] 未找到 {from_currency}->{to_currency} 汇率")
        return None
    return rate
