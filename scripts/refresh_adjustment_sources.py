"""Pre-warm only corporate-action events, including during the regular session.

Example: python3 scripts/refresh_adjustment_sources.py --market HK --limit 1000 --budget 420
Use a separate timer ahead of the close, also on half days. Run again to collect
new names after the close. This script never sends notifications or publishes ranks.
"""
import argparse
from contextlib import closing
from datetime import date, datetime, timezone, timedelta
import json
from pathlib import Path
import sqlite3
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from modules.monitor import adjustment_sources as factors
from modules.monitor import forward_book
from modules.monitor.slow_trend import canonical, equity, sessions, VERSION


def candidates(root,m,end,scope='rank'):
    """Fetch previous observed members first, never use post-session rows."""
    folder=root/'data/slow_trend'
    ordered=[]
    for d in reversed(sessions(m,end,3)):
        for v in dict.fromkeys((VERSION,'slow-7')):
            book=forward_book.frozen_session(folder,m,d,v)
            if book is None:
                continue
            data=book['data']
            ordered.extend(r['symbol'] for r in data.get('rows',[])
                           if equity(r['symbol'],r.get('name') or '',m))
            ordered.extend(sorted(data.get('follow_results',{})))
            break
        if ordered:
            break
    if scope=='core':
        return list(dict.fromkeys(ordered))
    # Until the current day's close, the previous actual close serves as seed.
    # Wider lookback is optional for cold-started or recently returning tickers.
    start=end-timedelta(days=90) if scope=='broad' else sessions(m,end,2)[0]
    stop=end+timedelta(days=int(m=='US'))
    with closing(sqlite3.connect(f'file:{root}/data/ledger.db?mode=ro',uri=True,timeout=2)) as db:
        seen=set(ordered)
        for raw,name,source,stamp in db.execute(
                'SELECT symbol,name,source,date FROM trenddailybar '
                'WHERE market=? AND date BETWEEN ? AND ? AND close>0 '
                'ORDER BY date DESC, amount DESC, symbol',
                (m,str(start),str(stop))):
            day=date.fromisoformat(stamp)
            if m=='US' and source!='trend_pool_history_backfill':
                day-=timedelta(days=1)
            if not raw or not start<=day<=end:
                continue
            s=canonical(raw,m)
            if s not in seen and equity(s,name or '',m):
                ordered.append(s)
                seen.add(s)
    return list(dict.fromkeys(ordered))


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--market',required=True,choices=tuple(factors.SOURCES))
    parser.add_argument('--session',type=date.fromisoformat,help='Expected exchange date YYYY-MM-DD')
    parser.add_argument('--limit',type=int,default=2500)
    parser.add_argument('--budget',type=int,default=800,help='Network time limit in seconds')
    parser.add_argument('--scope',choices=('core','rank','broad'),default='rank')
    opts=parser.parse_args(argv)
    m=opts.market
    end=factors.session_at(m,datetime.now(timezone.utc))
    if opts.session and opts.session!=end:
        parser.error(f'Expected opened exchange session {end}')
    if not 0<=opts.limit<=20000 or not 0<=opts.budget<=7200:
        parser.error('limit must be 0..20000, budget must be 0..7200')
    selected=candidates(ROOT,m,end,opts.scope)
    stats=factors.refresh(ROOT,m,end,selected,limit=opts.limit,budget=opts.budget)
    available=factors.load(ROOT,m,end)
    covered=sum(s in available for s in selected)
    print(json.dumps({'market':m,'session_date':str(end),'scope':opts.scope,
                      'eligible':len(selected),'available':covered,
                      'missing':len(selected)-covered,'collector':stats},sort_keys=True))
    if stats.keys() & {'rate_stop','failure_stop','wrong_session','session_rolled'}:
        return 1
    if selected and covered < .90*len(selected):
        return 1
    return 0


if __name__=='__main__':
    raise SystemExit(main())
