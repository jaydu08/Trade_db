"""Resumable, locked public-source backfill; no changes to frozen QVIX or TG."""
import argparse,fcntl,json,sys
from datetime import datetime,timezone
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from modules.quant.store import Store
from modules.quant.cyb_iv import Collector

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--root',type=Path,default=Path(__file__).resolve().parents[1]);p.add_argument('--start',default='2025-11-01');a=p.parse_args()
    store=Store(a.root)
    with (store.root/'run.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        result=Collector(store,datetime.now(timezone.utc)).collect(backfill=True,start=a.start)
        print(json.dumps(result,ensure_ascii=False))
    store.db.close()
