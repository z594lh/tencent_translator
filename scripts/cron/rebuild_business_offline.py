"""停写后手工离线核对。默认回滚，指定 --apply 才写入，不放入定时任务。"""
import argparse
import sys
from pathlib import Path
from dotenv import load_dotenv

root = Path(__file__).resolve().parents[2]
sys.path.insert(0,str(root))
load_dotenv(root/'.env',override=True)
from services.mysql_service import get_db_connection
from services.business_reports.history import rebuild


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--shop-id',type=int)
    parser.add_argument('--apply',action='store_true')
    args = parser.parse_args()
    db = get_db_connection()
    try:
        rebuild(db,args.shop_id,args.apply)
        print('已提交' if args.apply else '试算结束，已回滚')
    finally:
        db.close()

