"""统一店铺财务入口。所有 --rebuild-* 参数仅使用本地数据库，未指定时执行定时同步。"""
import argparse
from pathlib import Path
import sys

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
load_dotenv(ROOT/'.env',override=True)


def main():
    from services.amazon_finance.sync import sync
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--rebuild-offline',dest='offline',action='store_const',const='all',help='只用本地原文补缺并重建订单、实际费率及日汇总')
    modes.add_argument('--rebuild-orders',dest='offline',action='store_const',const='orders',help='离线重建订单商品和实际费率')
    modes.add_argument('--rebuild-rates',dest='offline',action='store_const',const='rates',help='离线重建实际费率')
    modes.add_argument('--backfill',action='store_true',help='联网回补平台流水，已有账本的离线迁移不要使用')
    modes.add_argument('--rebuild-daily',action='store_true',help='仅按数据库现有流水重建日汇总，不访问亚马逊')
    parser.add_argument('--shop-id',type=int)
    return 0 if sync(**vars(parser.parse_args())) else 1


if __name__ == '__main__':
    sys.exit(main())
