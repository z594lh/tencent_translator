"""独立店铺财务任务。--local 仅导入旧流水，--backfill 复核现有历史期间。"""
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
    modes.add_argument('--local',action='store_true')
    modes.add_argument('--backfill',action='store_true')
    parser.add_argument('--shop-id',type=int)
    return 0 if sync(**vars(parser.parse_args())) else 1


if __name__ == '__main__':
    sys.exit(main())
