"""Build a validated per-market board and atomically swap only successful results."""
import fcntl
import json
import sys
import traceback
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
load_dotenv(ROOT/'.env')
from modules.monitor.slow_trend import BJT, TIERS, gather, rank, endpoint
from modules.ingestion.institutional_factor import get_institutional_change_map


def update(folder,m):
    path=folder/f'{m}.json'
    end=endpoint(m,datetime.now(BJT))
    if path.exists() and json.loads(path.read_text()).get('session_date')==str(end):
        return
    cache=folder/f'{m}.history.json'
    previous=json.loads(cache.read_text()) if cache.exists() else None
    if previous and previous['market']==m and previous['session_date']==str(end):
        data=previous
    else:
        data=gather(ROOT,m,end,previous)
    print(m,end,data['counts'],flush=True)
    board=rank(data,get_institutional_change_map)
    if endpoint(m,datetime.now(BJT))!=end:
        raise ValueError('session rolled during collection')
    cached=cache.with_suffix('.tmp')
    cached.write_text(json.dumps(data,ensure_ascii=False,allow_nan=False))
    cached.replace(cache)
    tmp=path.with_suffix('.tmp')
    tmp.write_text(json.dumps(board,ensure_ascii=False,allow_nan=False))
    tmp.replace(path)
    print(m,'published',board['counts'],flush=True)


if __name__=='__main__':
    folder=ROOT/'data/slow_trend'
    folder.mkdir(exist_ok=True,parents=True)
    failed=False
    with (folder/'update.lock').open('w') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        for market in TIERS:
            try:
                update(folder,market)
            except Exception:
                traceback.print_exc()
                failed=True
    sys.exit(int(failed))
