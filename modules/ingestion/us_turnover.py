"""Dated, vendor-reported US dollar turnover. Never infer notional from a close.

Keep raw share counts beside the amount for verification. The historical
secondary source is restricted to dated, independently matched slow-pool bars.
"""
from collections import Counter
from contextlib import closing
from datetime import date, datetime, timezone
import json
import logging
import math
from pathlib import Path
import re
import sqlite3
import time

import requests

from modules.ingestion.session_amounts import same_close, valid
from modules.market_sessions import NY, us_close_at, us_is_session, us_last_completed, us_ticker

LOG = logging.getLogger(__name__)
PRIMARY = 'Tencent US regular close (USD)'
HISTORY = 'Sina US daily reported (USD)'
URL = 'https://stock.finance.sina.com.cn/usstock/api/jsonp.php/var%20data=/US_MinKService.getDailyK'
SCHEMA = """
CREATE TABLE IF NOT EXISTS cash (
    day TEXT NOT NULL, symbol TEXT NOT NULL, source TEXT NOT NULL,
    close REAL NOT NULL, amount REAL NOT NULL, shares REAL NOT NULL,
    low REAL NOT NULL, high REAL NOT NULL, observed_at TEXT, checked_at TEXT NOT NULL,
    currency TEXT NOT NULL CHECK(currency='USD'),
    PRIMARY KEY(day,symbol,source)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS imported(day TEXT PRIMARY KEY,checked_at TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS attempted(symbol TEXT PRIMARY KEY,day TEXT NOT NULL) WITHOUT ROWID;
"""
SYMBOL = re.compile(r'[A-Z][A-Z0-9]{0,9}(?:[.-][A-Z0-9]{1,3})?')


def path(root):
    return Path(root)/'data/market_evidence/US.turnover.db'


def _connect(root):
    p=path(root)
    p.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    db=sqlite3.connect(p,timeout=4)
    db.executescript(SCHEMA)
    return db


def _stamp(s):
    ts=datetime.fromisoformat(str(s).replace('Z','+00:00'))
    if ts.tzinfo is None:
        raise ValueError('expected aware US observation')
    return ts.astimezone(timezone.utc)


def _bar(day,symbol,source,close,amount,shares,low,high,observed,checked):
    if (not SYMBOL.fullmatch(symbol) or not us_is_session(day) or checked<us_close_at(day)
            or not all(map(valid,(close,amount,shares,low,high)))
            or not low<=close<=high or not low-.01<=amount/shares<=high+.01):
        return None
    return (str(day),symbol,source,close,amount,shares,low,high,
            observed.isoformat() if observed else None,checked.isoformat(),'USD')


def _primary(day,items,cutoff):
    out={}; conflicts=set()
    for x in items:
        try:
            sym=us_ticker(x['symbol'])
            checked=_stamp(x['collected_at'])
            t=_stamp(x['observed_at'])
            if (x['provider']!='Tencent' or x['session_date']!=str(day)
                    or x.get('currency','USD')!='USD' or x.get('amount_basis','provider_reported')!='provider_reported'
                    or x.get('session_scope','regular')!='regular' or x.get('adjustment','unadjusted')!='unadjusted'
                    or x.get('amount_unit','USD')!='USD' or x.get('amount_quality','observed') not in ('observed','verified')
                    or t.astimezone(NY).date()!=day or not us_close_at(day)<=t<=checked<=cutoff
                    or us_last_completed(checked)!=day):
                continue
            bar=_bar(day,sym,PRIMARY,x['price'],x['amount'],x['volume'],x['low'],x['high'],t,checked)
            if not bar:
                continue
            if sym in out and bar[3:8]!=out[sym][3:8]:
                conflicts.add(sym)
            out[sym]=bar
        except (KeyError,TypeError,ValueError,OverflowError):
            continue
    return [v for s,v in out.items() if s not in conflicts]


def _write(db,bars):
    before=db.total_changes
    db.executemany('INSERT OR IGNORE INTO cash VALUES(?,?,?,?,?,?,?,?,?,?,?)',bars)
    return db.total_changes-before


def live_bars(end,quotes,now):
    """Reuse the already requested close. No additional call for a daily observation."""
    items=[]
    for s,q in quotes.items():
        if (q.get('us_cash_identity_verified') is False or q.get('provider')!='Tencent'
                or q.get('currency')!='USD' or us_ticker(q.get('symbol'))!=s
                or q.get('session_scope')!='regular' or q.get('amount_basis')!='provider_reported'):
            continue
        try:
            stamp=datetime.fromisoformat(q['timestamp'])
            if stamp.tzinfo is None:
                if q.get('timestamp_timezone')!=NY.key:
                    continue
                stamp=stamp.replace(tzinfo=NY)
            items.append(dict(q,session_date=str(end),observed_at=stamp.isoformat(),
                              collected_at=now.isoformat(),low=q.get('day_low')))
        except (ValueError,KeyError,TypeError):
            continue
    return _primary(end,items,now)


def save_live(root,end,quotes,now):
    return save_bars(root,live_bars(end,quotes,now))


def save_bars(root,bars):
    if not bars:
        return 0
    with closing(_connect(root)) as db, db:
        return _write(db,bars)


def sync_archives(root,end,now=None):
    """Import the original dated observations once per completed NY session."""
    from modules.monitor.slow_trend import sessions
    now=now or datetime.now(timezone.utc)
    total=0
    with closing(_connect(root)) as db:
        done={r[0] for r in db.execute('SELECT day FROM imported')}
        for d in sessions('US',end,40):
            f=Path(root)/'data/agent_us_closes'/f'{d}.json'
            if str(d) in done or not f.is_file():
                continue
            try:
                obj=json.loads(f.read_text())
                checked=_stamp(obj['generated_at'])
                if (obj['quality']!='ok' or obj['session_date']!=str(d) or checked>now
                        or not isinstance(obj['items'],list)):
                    continue
                rows=_primary(d,obj['items'],now)
            except (OSError,KeyError,ValueError,TypeError):
                LOG.warning('Invalid US turnover archive for %s',d)
                continue
            if rows:
                with db:
                    total+=_write(db,rows)
                    db.execute('INSERT OR IGNORE INTO imported VALUES(?,?)',(str(d),checked.isoformat()))
    return total


def lookup(root,days,symbols,cutoff=None,*,with_shares=False,anchors=None):
    """Return the first eligible source for each ticker and actual session."""
    cutoff=_stamp(cutoff or datetime.now(timezone.utc))
    keys={us_ticker(s) for s in symbols}
    dates=sorted({str(d) for d in days})
    if not keys or not dates or not path(root).is_file():
        return {}
    stmt="SELECT day,symbol,close,amount,source,checked_at,shares FROM cash WHERE currency='USD' AND checked_at<=?"
    stmt+=' AND day IN ('+','.join('?' for d in dates)+')'
    result={}
    try:
        with closing(sqlite3.connect(f'file:{path(root)}?mode=ro',uri=True,timeout=1)) as db:
            for d,s,p,a,src,stamp,v in db.execute(stmt,(cutoff.isoformat(),*dates)):
                if s not in keys or src not in (PRIMARY,HISTORY) or not valid(a):
                    continue
                if anchors is not None:
                    x=anchors.get((s,d))
                    if not x or not same_close(x[0],p) or not shares_match(x[1],v):
                        continue
                if (s,d) not in result or src==PRIMARY:
                    result[s,d]=(p,a,src,stamp,v) if with_shares else (p,a,src,stamp)
    except sqlite3.Error as exc:
        LOG.warning('US turnover cache unavailable (%s)',type(exc).__name__)
        return {}
    return result


def shares_match(a,b):
    # Daily feeds may differ by small corrections. Larger gaps are not reconciled.
    return valid(a) and valid(b) and math.isclose(a,b,rel_tol=.001)


def _aligned(root,days,rows,cutoff=None):
    anchors={(s,str(d)):(p,v) for s,r in rows.items()
             for d,p,v in zip(days,r['prices'][-40:],r['volume'][-40:],strict=True)}
    return lookup(root,days,set(rows),cutoff,with_shares=True,anchors=anchors)


def parse_history(symbol,text,checked,days):
    # Static JSON inside a callback. Never execute the response as JavaScript.
    if not re.fullmatch(r'[A-Z]{1,5}',symbol) or len(text)>5_000_000:
        raise ValueError('unknown symbol or oversized history')
    key='var data=('
    if text.count(key)!=1 or not text.rstrip().endswith(');'):
        raise ValueError('malformed history')
    bars=json.loads(text.split(key,1)[1].rstrip()[:-2])
    if not isinstance(bars,list):
        raise ValueError('bad history shape')
    return dict(symbol=symbol,checked_at=checked.isoformat(),
                rows=[r for r in bars if isinstance(r,dict) and r.get('d') in days])


def validated_history(symbol,raw,row,days,primary,cutoff):
    """Require per-day price and share confirmation, plus independent cash overlaps.

    History has no echoed identity. Bind it to a unique requested ticker and
    at least three independently priced, volume-matched observations. A latest
    vendor bar may still be partial, so only previous sessions are accepted.
    """
    checked=_stamp(raw['checked_at'])
    if (not re.fullmatch(r'[A-Z]{1,5}',symbol) or symbol!=raw.get('symbol') or row['symbol']!=symbol
            or checked>cutoff or len(days)!=40):
        return []
    anchors={str(d):(d,p,v) for d,p,v in zip(days,row['prices'][-40:],row['volume'][-40:],strict=True)}
    latest=us_last_completed(checked)
    good={}; conflicts=set()
    for r in raw['rows']:
        try:
            key=r['d']
            if key not in anchors:
                continue
            d,p,v=anchors[key]
            if d>=latest:
                continue
            close,amount,shares,low,high=(float(r[k]) for k in ('c','a','v','l','h'))
            if not same_close(close,p) or not shares_match(v,shares):
                continue
            bar=_bar(d,symbol,HISTORY,close,amount,shares,low,high,None,checked)
            if not bar:
                continue
            if key in good and good[key]!=bar:
                conflicts.add(key)
            good[key]=bar
        except (KeyError,ValueError,TypeError,OverflowError):
            continue
    good={k:v for k,v in good.items() if k not in conflicts}
    matches=[]
    for k,bar in good.items():
        observed=primary.get((symbol,k))
        if observed and observed[2]==PRIMARY:
            matches.append(same_close(bar[3],observed[0]) and math.isclose(bar[4],observed[1],rel_tol=.01))
    if len(good)<3 or len(matches)<3 or sum(matches)<max(3,.9*len(matches)):
        return []
    return [bar for k,bar in good.items() if (symbol,k) not in primary]


def supplement(root,data,end,*,limit=8,raw_dir=None):
    """Bounded update for missing bars. raw_dir is a private offline backfill."""
    from modules.monitor.slow_trend import features, sessions
    if data.get('market')!='US' or data.get('session_date')!=str(end):
        raise ValueError('history session mismatch')
    days=sessions('US',end,40)
    rows={r['symbol']:r for r in data['rows']}
    symbols={r['symbol'] for r in features(data) if re.fullmatch(r'[A-Z]{1,5}',r['symbol'])}
    cash=_aligned(root,days,{s:rows[s] for s in symbols})
    todo={}
    for s in symbols:
        gaps=[d for d in days[:-1] if (s,str(d)) not in cash]
        if gaps:
            todo[s]=gaps
    stats=Counter(missing_symbols=len(todo),stored=0,requested=0,errors=0,stopped=0)
    deadline=time.monotonic()+24
    with closing(_connect(root)) as db, requests.Session() as client:
        tried=dict(db.execute('SELECT symbol,day FROM attempted'))
        if raw_dir is None and tried.get('*')==str(end):
            return dict(stats,stopped=1)
        for s in sorted(todo,key=lambda s:(tried.get(s,''),-len(todo[s]),s)):
            if raw_dir is None and (stats['requested']>=min(8,limit) or time.monotonic()>=deadline):
                break
            if raw_dir is None and tried.get(s)==str(end):
                continue
            try:
                if raw_dir is not None:
                    f=Path(raw_dir)/(s+'.json')
                    if not f.is_file():
                        continue
                    raw=json.loads(f.read_text())
                else:
                    with db:
                        db.execute('INSERT OR REPLACE INTO attempted VALUES(?,?)',(s,str(end)))
                    stats['requested']+=1
                    time.sleep(.8)
                    response=client.get(URL,params=dict(symbol=s,type='day',amount=50),
                        headers={'User-Agent':'Mozilla/5.0'},allow_redirects=False,timeout=(3,6))
                    if response.status_code in (401,403,429,501):
                        with db:
                            db.execute('INSERT OR REPLACE INTO attempted VALUES(?,?)',('*',str(end)))
                        stats['stopped']+=1
                        break
                    response.raise_for_status()
                    raw=parse_history(s,response.content.decode('utf8'),datetime.now(timezone.utc),
                                      {str(d) for d in days})
                observations=validated_history(s,raw,rows[s],days,cash,datetime.now(timezone.utc))
                with db:
                    stats['stored']+=_write(db,observations)
                    if raw_dir is not None:
                        db.execute('INSERT OR REPLACE INTO attempted VALUES(?,?)',(s,str(end)))
            except (OSError,ValueError,TypeError,KeyError,requests.RequestException):
                stats['errors']+=1
    return dict(stats)


def overlay(root,panel,days,cutoff,quality):
    for (s,raw),(close,amount,provider,stamp) in lookup(root,days,set(panel),cutoff).items():
        day=date.fromisoformat(raw)
        bar=panel[s].get(day)
        if not bar or valid(bar[1]):
            continue
        if not same_close(bar[0],close):
            quality['amount_close_mismatch']+=1
            continue
        panel[s][day]=(bar[0],amount,*bar[2:4],provider,stamp)
        quality['supplemental_amounts']+=1


def attach(root,data,end,cutoff=None):
    """Freeze every daily observation together with its provenance, without interpolation."""
    from modules.monitor.slow_trend import sessions
    if data.get('market')!='US' or data.get('session_date')!=str(end):
        raise ValueError('wrong US turnover session')
    days=sessions('US',end,40)
    records=_aligned(root,days,{r['symbol']:r for r in data['rows']},cutoff)
    for row in data['rows']:
        amounts,sources,stamps=[],[],[]
        for d,p,v in zip(days,row['prices'][-40:],row['volume'][-40:],strict=True):
            obs=records.get((row['symbol'],str(d)))
            if obs and same_close(p,obs[0]) and shares_match(v,obs[4]):
                amounts.append(obs[1])
                sources.append(obs[2])
                stamps.append(obs[3])
            else:
                amounts.append(None)
                sources.append(None)
        row.update(cash_observed=amounts,cash_provider=sources,cash_checked_at=max(stamps,default=None))
