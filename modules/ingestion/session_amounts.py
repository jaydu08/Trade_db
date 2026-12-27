"""Private, dated turnover observations. No external requests on the website read path."""
from contextlib import closing
from datetime import date, datetime, timezone
from pathlib import Path
import logging
import math
import sqlite3
import time

from modules.ingestion import cn_turnover, hk_turnover

LOG=logging.getLogger(__name__)
CN_SOURCE='BaoStock daily A shares (CNY)'
EM_SOURCE='Eastmoney unadjusted daily'
PRIMARY={'CN':CN_SOURCE,'HK':hk_turnover.SOURCE}
UNIT={'CN':'CNY','HK':'HKD'}
SCHEMA="""
CREATE TABLE IF NOT EXISTS turnover(
 market TEXT NOT NULL, day TEXT NOT NULL, symbol TEXT NOT NULL, source TEXT NOT NULL,
 close REAL NOT NULL, amount REAL NOT NULL, checked_at TEXT NOT NULL, currency TEXT NOT NULL,
 PRIMARY KEY(market,day,symbol,source)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS batches(
 market TEXT NOT NULL, day TEXT NOT NULL, source TEXT NOT NULL, checked_at TEXT NOT NULL,
 rows INTEGER NOT NULL, PRIMARY KEY(market,day,source)) WITHOUT ROWID;
"""


def db_path(root):
    return Path(root)/'data'/'market_evidence'/'turnover.db'


def valid(v):
    return isinstance(v,(int,float)) and not isinstance(v,bool) and math.isfinite(v) and v>0


def same_close(a,b):
    return valid(a) and valid(b) and math.isclose(a,b,abs_tol=.00001,rel_tol=.000001)


def store(root,market,day,rows,source,*,full=True):
    if not rows or market not in PRIMARY or source not in (PRIMARY[market],EM_SOURCE):
        return 0
    stamp=datetime.now(timezone.utc).isoformat()
    values=[(market,str(day),s,source,close,amount,stamp,UNIT[market])
            for s,(close,amount) in rows.items() if len(s)==(6 if market=='CN' else 5)
            and s.isascii() and s.isdigit() and valid(close) and valid(amount)]
    if not values or (full and len(values)<1000):
        return 0
    path=db_path(root)
    path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    with closing(sqlite3.connect(path,timeout=4)) as db, db:
        db.executescript(SCHEMA)
        db.executemany("INSERT OR IGNORE INTO turnover VALUES(?,?,?,?,?,?,?,?)",values)
        if full:
            db.execute("INSERT OR IGNORE INTO batches VALUES(?,?,?,?,?)",
                       (market,str(day),source,stamp,len(values)))
    return len(values)


def complete_days(root,market):
    path=db_path(root)
    if not path.is_file():
        return set()
    with closing(sqlite3.connect(f'file:{path}?mode=ro',uri=True)) as db:
        return {date.fromisoformat(d) for (d,) in db.execute(
            "SELECT day FROM batches WHERE market=? AND source=?",(market,PRIMARY[market]))}


def collect(root,market,days,*,timeout=50):
    """Newly published dates first. Missing batches are retried on the next scheduled call."""
    todo=sorted(set(days)-complete_days(root,market),reverse=True)
    if not todo:
        return {}
    if market=='HK':
        def quotes():
            for day in todo:
                yield day,hk_turnover.fetch(day)
                if len(todo)>1:
                    time.sleep(.45)
        observations=quotes()
    else:
        observations=cn_turnover.fetch_many(todo,timeout=timeout).items()
    return {str(d):store(root,market,d,rows,PRIMARY[market]) for d,rows in observations}


def lookup(root,market,days,symbols,cutoff=None):
    """A read only join with an actual observation time cutoff."""
    if not days or not symbols or market not in UNIT:
        return {}
    path=db_path(root)
    if not path.is_file():
        return {}
    cutoff=cutoff or datetime.now(timezone.utc)
    if cutoff.tzinfo is None:
        raise ValueError('turnover requires timezone-aware cutoff')
    symbols=set(symbols)
    dates=sorted({str(d) for d in days})
    placeholders=','.join('?' for _ in dates)
    query=f"""SELECT day,symbol,close,amount,source,checked_at FROM turnover
        WHERE market=? AND currency=? AND day IN ({placeholders}) AND checked_at<=?"""
    # Keep the read pass small when only a handful of tickers is requested.
    keys=sorted(symbols) if len(symbols)+len(dates)<950 else []
    if keys:
        query+=' AND symbol IN ('+','.join('?' for _ in keys)+')'
    out={}
    try:
        with closing(sqlite3.connect(f'file:{path}?mode=ro',uri=True,timeout=1)) as db:
            for d,s,price,amount,source,stamp in db.execute(query,(
                    market,UNIT[market],*dates,cutoff.astimezone(timezone.utc).isoformat(),*keys)):
                if s not in symbols or source not in (PRIMARY[market],EM_SOURCE) or not valid(amount):
                    continue
                if (s,d) not in out or source==PRIMARY[market]:
                    out[s,d]=(price,amount,source,stamp)
    except sqlite3.Error as exc:
        LOG.warning('Turnover cache unavailable: %s', type(exc).__name__)
        return {}
    return out

def overlay(root,market,panel,days,cutoff,quality):
    """Never create a price bar. Record the amount provider separately from price."""
    quotes=lookup(root,market,days,set(panel),cutoff)
    for (symbol,raw),(close,amount,provider,stamp) in quotes.items():
        day=date.fromisoformat(raw)
        bar=panel[symbol].get(day)
        if not bar:
            continue
        if not same_close(close,bar[0]):
            quality['amount_close_mismatch']+=1
            continue
        if valid(bar[1]):
            continue
        panel[symbol][day]=(bar[0],amount,*bar[2:4],provider,stamp)
        quality['supplemental_amounts']+=1
