"""仅允许选择当前供应商的环境变量别名，配置和审计不接触密钥。"""
import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[3]/'.env',override=False)


def credentials(provider):
    prefix=provider.upper()+'_API_KEY'
    result={'default':prefix}
    for key in os.environ:
        if key.startswith(prefix+'_'):
            name=key[len(prefix)+1:]
            if name.lower()!='default' and name.isalnum() and len(name)<=128 and os.getenv(key,'').strip():
                result[name]=key
    return result


def value(provider,slot='default'):
    name=provider.upper()+'_API_KEY' if slot=='default' else credentials(provider).get(slot)
    return os.getenv(name,'').strip() if name else ''
