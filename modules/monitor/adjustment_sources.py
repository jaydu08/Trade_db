"""Dated Sina forward adjustment events. Only refresh() performs network I/O.

A factor is effective on its ex-date. CN price / f, HK price * f, US price * f + c.
Source conventions: akshare/stock/quote/stock_{zh_a,hk,us}_sina.py.
Keep the observed session, never attach today's events to an earlier replay.
"""
from bisect import bisect_right
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
import fcntl
import gzip
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from zoneinfo import ZoneInfo
import zlib

import requests

from modules.market_sessions import NY, us_is_session, us_last_completed
from scripts.agent_market_calendar import closed_reason

SOURCES = {'CN':'Sina CN qfq','HK':'Sina HK qfq','US':'Sina US qfq'}
BAO = 'BaoStock CN foreAdjustFactor'
YAHOO = 'Yahoo US verified unchanged adjusted closes'
SYMBOLS = {'CN':r'[03689][0-9]{5}', 'HK':r'[0-9]{5}', 'US':r'[A-Z]{1,5}(?:\.[AB])?'}
BJT = ZoneInfo('Asia/Shanghai')
URL = 'https://finance.sina.com.cn/'
MIN_INTERVAL = .25
_BAD = (KeyError, IndexError, TypeError, ValueError, OverflowError, AttributeError)


def source_label(m):
    return SOURCES[m]+{'CN':' / '+BAO,'US':' / '+YAHOO,'HK':''}[m]


def _provider(m, source):
    return source==SOURCES[m] or (m=='CN' and source==BAO) or (m=='US' and source==YAHOO)


def session_at(m, now):
    """Start collecting after the regular open. A factor never proves a close."""
    if now.tzinfo is None or m not in SOURCES:
        raise ValueError('unknown venue or missing timezone')
    local = now.astimezone(NY if m == 'US' else BJT)
    d = local.date() - timedelta(days=int((local.hour, local.minute) < (9, 30)))
    return _session(m,d)


@lru_cache(maxsize=256)
def _session(m,d):
    if m != 'US' and d.year not in (2026, 2027):
        raise ValueError('unverified calendar')
    while (not us_is_session(d) if m=='US' else closed_reason(m,d)):
        d -= timedelta(days=1)
    return d


def _identity(m, s):
    if not isinstance(s,str) or not re.fullmatch(SYMBOLS[m],s):
        raise ValueError('symbol')
    if m=='US':
        return s.replace('.','$')+'_qfq', f'us_stock/company/reinstatement/{s}_qfq.js'
    if m=='HK':
        return 'hk'+s+'qfq', f'stock/hkstock/{s}/qfq.js'
    code = ('bj' if s.startswith(('8','92')) else 'sh' if s.startswith(('6','9')) else 'sz')+s
    return code+'qfq', f'realstock/company/{code}/qfq.js'


def _finite(x):
    if isinstance(x,bool) or not math.isfinite(float(x)):
        raise ValueError('not_finite')
    return float(x)


def _events(m, end, rows):
    """Require an exact final anchor and a complete, strictly ordered record."""
    if not isinstance(rows,list) or not 0 < len(rows) <= 5000:
        raise ValueError('event_count')
    out = []
    for stamp, factor, cash in rows:
        d = date.fromisoformat(stamp)
        f, c = _finite(factor), _finite(cash)
        if stamp!=str(d) or d>end or (out and stamp <= out[-1][0]):
            raise ValueError('event_date')
        if d.year>=2026 and _session(m,d)!=d:
            raise ValueError('non_session_event')
        if f<=0 or (m!='US' and c!=0):
            raise ValueError('event_value')
        out.append([stamp,f,c])
    if out[-1][1:] != [1.,0.]:
        raise ValueError('event_anchor')
    return out


def parse(m, symbol, end, raw, checked):
    """Read the literal provider data, never execute JavaScript."""
    if session_at(m,checked)!=end:
        raise ValueError('wrong_session')
    name,_ = _identity(m,symbol)
    prefix,_,text = raw.partition('=')
    if prefix.strip() != 'var '+name:
        raise ValueError('identity')
    text = text.lstrip()
    body,n = json.JSONDecoder().raw_decode(text)
    tail = text[n:].strip().lstrip(';').strip()
    if tail and not (tail.startswith('/*') and tail.endswith('*/')):
        raise ValueError('trailing_content')
    data = body['data']
    if not isinstance(data,list) or type(body.get('total')) is not int or len(data)!=body['total']:
        raise ValueError('incomplete')
    rows = [[x['d'],x['f'],x['c'] if m=='US' else 0.] for x in reversed(data)]
    events = _events(m,end,rows)
    # Keep one initial anchor before the longest supported price window.
    start = str(end-timedelta(days=450))
    j = max(0, bisect_right(events, start, key=lambda row:row[0])-1)
    return dict(market=m,symbol=symbol,source=SOURCES[m],session_date=str(end),
                checked_at=checked.isoformat(),factors=events[j:])


def adjust(record, day, price, source=None):
    """Return a forward-adjusted price, leaving missing/invalid inputs unknown."""
    if not record:
        return None
    try:
        m=record['market']
        if not isinstance(day,date) or not _provider(m,record['source']):
            return None
        stamp=str(day)
        if stamp>record['session_date']:
            return None
        events=record['factors']
        i=bisect_right(events,stamp,key=lambda row:row[0])-1
        if i<0:
            return None
        _,f,c=events[i]
        # Yahoo's close has already been adjusted for splits known when
        # collected. A reused vintage could predate that split. Never guess.
        if m=='US' and f!=1. and str(source).lower().startswith('yahoo'):
            return None
        p=_finite(price)
        if record['source']==YAHOO:
            original=record['checked_closes'].get(stamp)
            if not original or not math.isclose(p,original,abs_tol=.0051,rel_tol=.00001):
                return None
        result=p/f if m=='CN' else p*f+c
        return result if p>0 and f>0 and math.isfinite(result) and result>0 else None
    except (*_BAD,ZeroDivisionError):
        return None


def path(root,m,end):
    if m not in SOURCES or type(end) is not date:
        raise ValueError('market_or_session')
    return Path(root)/'data/market_evidence/factors'/f'{m}.{end}.v1.json.gz'


def _now():
    return datetime.now(timezone.utc)


def load(root,m,end,cutoff=None):
    """Local-only lookup. Only accept evidence already present at the report cutoff."""
    if cutoff is not None and cutoff.tzinfo is None:
        raise ValueError('timezone required')
    at=min(cutoff,_now()) if cutoff is not None else _now()
    try:
        with gzip.open(path(root,m,end),'rt',encoding='utf8') as fp:
            data=json.loads(fp.read(24_000_000))
        if data['market']!=m or data['session_date']!=str(end) or not isinstance(data['rows'],dict):
            return {}
    except (OSError,EOFError,zlib.error,*_BAD):
        return {}
    valid={}
    for s,r in data['rows'].items():
        try:
            _identity(m,s)
            checked=datetime.fromisoformat(r['checked_at'])
            if (r['symbol']!=s or r['session_date']!=str(end) or not _provider(m,r['source']) or
                    r['market']!=m or checked>at or session_at(m,checked)!=end):
                continue
            r['factors']=_events(m,end,r['factors'])
            valid[s]=r
        except _BAD:
            continue
    return valid


def _save(root,m,end,cache):
    target=path(root,m,end)
    target.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    tmp=target.with_suffix(f'.{os.getpid()}.tmp')
    try:
        with gzip.open(tmp,'wt',encoding='utf8',compresslevel=3) as fp:
            json.dump(dict(market=m,session_date=str(end),rows=cache), fp,
                      separators=(',',':'),allow_nan=False)
        tmp.replace(target)
    finally:
        tmp.unlink(missing_ok=True)


def _bao_parse(symbol,end,rows,checked):
    """BaoStock multiplies by foreAdjustFactor. Store reciprocal for CN division."""
    if session_at('CN',checked)!=end:
        raise ValueError('wrong_session')
    var,_=_identity('CN',symbol)
    expected=var[:2]+'.'+symbol
    events=[]
    for row in rows:
        if row['code']!=expected:
            raise ValueError('identity')
        multiplier=_finite(row['foreAdjustFactor'])
        if multiplier<=0:
            raise ValueError('invalid_multiplier')
        events.append([row['dividOperateDate'],1./multiplier,0.])
    return dict(market='CN',symbol=symbol,source=BAO,session_date=str(end),
                checked_at=checked.isoformat(),factors=_events('CN',end,events))


def _bao_collect(symbols,end,left):
    """Single bounded login, isolate BaoStock's process-global connection."""
    job="""
import baostock as bs
from contextlib import redirect_stdout
import json,sys
rows={}
with redirect_stdout(sys.stderr):
    if bs.login().error_code=='0':
        try:
            for code in sys.argv[2:]:
                q=bs.query_adjust_factor(code=code,start_date='2000-01-01',end_date=sys.argv[1])
                values=[]
                while q.error_code=='0' and q.next():
                    values.append(dict(zip(q.fields,q.get_row_data(),strict=True)))
                if q.error_code=='0' and values:
                    rows[code[3:]]=values
        finally:
            bs.logout()
print(json.dumps(rows))
"""
    batch=symbols[:12]
    codes=[_identity('CN',s)[0][:2]+'.'+s for s in batch]
    try:
        reply=subprocess.run([sys.executable,'-c',job,str(end),*codes],timeout=min(20.,left),
                             check=True,text=True,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
        data=json.loads(reply.stdout)
    except (subprocess.SubprocessError,OSError,ValueError):
        return {}
    result={}
    for s in batch:
        try:
            result[s]=_bao_parse(s,end,data[s],_now())
        except _BAD:
            continue
    return result


def _yahoo_unchanged(symbol,end,chart,checked):
    """Only use the post-event suffix with matching actual and adjusted closes."""
    meta=chart['meta']
    if (us_last_completed(checked)!=end or session_at('US',checked)!=end or
            meta['symbol']!=symbol.replace('.','-') or meta.get('currency')!='USD' or
            meta.get('instrumentType')!='EQUITY' or meta.get('exchangeTimezoneName')!=NY.key):
        raise ValueError('unconfirmed_yahoo')
    events=chart.get('events',{})
    if any(items for kind,items in events.items() if kind!='dividends'):
        raise ValueError('corporate_action')
    start=max((datetime.fromtimestamp(e['date'],NY).date()
               for e in events.get('dividends',{}).values()), default=date.min)
    data=chart['indicators']
    closes={}
    for ts,p,q in zip(chart['timestamp'],data['quote'][0]['close'],
                      data['adjclose'][0]['adjclose'],strict=True):
        d=datetime.fromtimestamp(ts,NY).date()
        if d<start:
            continue
        if d>end or str(d) in closes or (d.year>=2026 and not us_is_session(d)):
            raise ValueError('invalid_yahoo_day')
        if p is None and q is None:
            continue
        if _finite(p)<=0 or not math.isclose(p,_finite(q),rel_tol=1e-7,abs_tol=.000001):
            raise ValueError('corporate_action')
        closes[str(d)]=p
    if str(end) not in closes or len(closes)<21:
        raise ValueError('incomplete_yahoo')
    return dict(market='US',symbol=symbol,source=YAHOO,session_date=str(end),
                checked_at=checked.isoformat(),factors=[[min(closes),1.,0.]],checked_closes=closes)


def _yahoo_collect(symbols,end,until):
    results={}
    if us_last_completed(_now())!=end:
        return results
    for s in symbols[:5]:
        left=until-time.monotonic()
        if left<2:
            break
        try:
            time.sleep(.5)
            r=requests.get('https://query1.finance.yahoo.com/v8/finance/chart/'+s.replace('.','-'),
                           params={'range':'1y','interval':'1d','events':'div,splits'},
                           headers={'User-Agent':'Mozilla/5.0'},timeout=(min(2,left/4),min(5,left/2)))
            if r.status_code in (401,403,429,501):
                break
            r.raise_for_status()
            chart=r.json()['chart']['result'][0]
            results[s]=_yahoo_unchanged(s,end,chart,_now())
        except (requests.RequestException,*_BAD):
            continue
    return results


def refresh(root,m,end,symbols,*,limit=500,budget=120):
    """Prepare missing events serially; same-session calls never replace evidence."""
    if m not in SOURCES or session_at(m,_now())!=end:
        return {'wrong_session':1}
    if limit<=0 or budget<=0:
        return {'requested':0}
    directory=path(root,m,end).parent
    directory.mkdir(mode=0o700,parents=True,exist_ok=True)
    with (directory/'collect.lock').open('a') as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return {'writer_busy':1}
        cache=load(root,m,end)
        missing=[s for s in dict.fromkeys(symbols) if isinstance(s,str) and
                 re.fullmatch(SYMBOLS[m],s) and s not in cache]
        if not missing:
            return {'requested':0}
        stop=directory/'rate-stop'
        if stop.exists() and time.time()-stop.stat().st_mtime<1800:
            return {'rate_stop':1,'requested':0}
        until=time.monotonic()+min(7200,budget)
        counts=Counter(requested=0)
        initial=len(cache)
        alternate=[]
        next_at=0.
        errors=0
        with requests.Session() as http:
            for s in missing[:min(20000,limit)]:
                left=until-max(next_at,time.monotonic())
                if left<.7:
                    counts['budget_stop']+=1
                    break
                if session_at(m,_now())!=end:
                    counts['session_rolled']+=1
                    break
                time.sleep(max(0.,next_at-time.monotonic()))
                next_at=time.monotonic()+MIN_INTERVAL
                _,link=_identity(m,s)
                counts['requested']+=1
                try:
                    r=http.get(URL+link,timeout=(min(2.,left/3),min(5.,left*2/3)),
                               allow_redirects=False)
                    if r.status_code in (401,403,429,501):
                        counts['rate_stop']+=1
                        stop.touch()
                        break
                    if r.status_code==404:
                        counts['unavailable']+=1
                        alternate.append(s)
                        continue
                    if r.status_code!=200:
                        raise requests.HTTPError()
                    if len(r.content)>400_000:
                        raise ValueError('too_large')
                    cache[s]=parse(m,s,end,r.content.decode('utf8'),_now())
                    errors=0
                except requests.RequestException:
                    counts['network_error']+=1
                    errors+=1
                except _BAD as exc:
                    if isinstance(exc,ValueError) and str(exc) in ('event_count','non_session_event'):
                        alternate.append(s)
                    counts['invalid']+=1
                    errors+=1
                if errors>=3:
                    counts['failure_stop']+=1
                    break
                if (len(cache)-initial)>0 and counts['requested']%100==0:
                    _save(root,m,end,cache)
        left=until-time.monotonic()
        if m=='CN' and alternate and left>2 and not counts['rate_stop']:
            backup=_bao_collect(alternate,end,left)
            counts['bao']=len(backup)
            cache.update(backup)
        if m=='US' and alternate and left>2 and not counts['rate_stop']:
            backup=_yahoo_collect(alternate,end,until)
            counts['yahoo']=len(backup)
            cache.update(backup)
        if len(cache)>initial:
            _save(root,m,end,cache)
            counts['ok']=len(cache)-initial
        return dict(counts)
