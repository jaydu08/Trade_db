"""Verified raw price and share paths for monitoring, never for extending the ranked pool."""
from datetime import date, datetime, timezone
from pathlib import Path
import gzip
import json
import logging
import math
import os
import re
import subprocess
import sys
import time
import zlib
from zoneinfo import ZoneInfo

import requests

from modules.ingestion import hk_turnover, session_amounts, us_turnover
from modules.ingestion.tencent_quote import quote_code
from modules.monitor.slow_trend import closed_quote, endpoint, equity, sessions

LOG = logging.getLogger(__name__)
BAO = 'BaoStock unadjusted shares'
HKEX = 'HKEX Daily Quotations (HKD shares)'
SINA = 'Sina CN daily + Tencent close'
TENCENT = 'Tencent CN close shares'
YAHOO = 'Yahoo US daily + Tencent close'
Y_CHECK = 'Yahoo HK daily cross-check'
BARS = 25
ERRORS = (KeyError, IndexError, ValueError, TypeError, AttributeError, OverflowError, OSError, EOFError, zlib.error)
CN_URL = 'https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20data=/CN_MarketDataService.getKLineData'
Y_URL = 'https://query1.finance.yahoo.com/v8/finance/chart/'


def _folder(root):
    return Path(root)/'data/market_evidence/follow'


def _load(path, market, end):
    try:
        data = json.loads(gzip.decompress(path.read_bytes()))
        checked = datetime.fromisoformat(data['checked_at'])
        if (checked.tzinfo is not None and checked <= datetime.now(timezone.utc)
                and data['market'] == market and data['end'] == str(end) and endpoint(market, checked)==end
                and isinstance(data['bars'], dict) and all(isinstance(v,dict) for v in data['bars'].values())):
            return data['bars']
    except ERRORS:
        pass
    return {}


def _save(path, market, end, bars):
    if not bars:
        return
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    data = dict(market=market, end=str(end), checked_at=datetime.now(timezone.utc).isoformat(), bars=bars)
    tmp = path.with_suffix('.%d.tmp' % os.getpid())
    tmp.write_bytes(gzip.compress(json.dumps(data, allow_nan=False, separators=(',', ':')).encode(), compresslevel=3))
    tmp.replace(path)


def _bar(close, volume, low=None, high=None, amount=None):
    if isinstance(close,bool) or isinstance(volume,bool):
        raise ValueError('invalid boolean price or shares')
    p, v = float(close), float(volume)
    if not math.isfinite(p) or p <= 0 or not math.isfinite(v) or v <= 0 or not v.is_integer():
        raise ValueError('invalid close or shares')
    if low is not None or high is not None:
        a, b = float(low), float(high)
        if not (0 < a <= p <= b and math.isfinite(b)):
            raise ValueError('invalid range')
        if amount is not None and not (a-.01 <= float(amount)/v <= b+.01 and float(amount)>0):
            raise ValueError('incompatible amount and share units')
    return p, int(v)


def _bao_series(symbol, days, fields, rows):
    """Return directly reported shares, retaining trading gaps and suspensions."""
    expected = quote_code(symbol, 'CN')
    out = {}
    for record in rows:
        x = dict(zip(fields, record, strict=True))
        if x['code'].replace('.', '') != expected or str(x['adjustflag']) != '3':
            raise ValueError('unexpected identity or adjustment')
        d = date.fromisoformat(x['date'])
        if d not in days or str(x['tradestatus']) != '1':
            continue
        if d in out:
            raise ValueError('duplicate bar')
        out[d] = _bar(x['close'], x['volume'], x['low'], x['high'], x['amount'])
    return out


def _bao_batch(symbols, days, budget):
    """BaoStock has process-global sockets. Stop slow requests at the caller's deadline."""
    job = """
import baostock as bs, json, sys, time
from contextlib import redirect_stdout
out = sys.stdout
with redirect_stdout(sys.stderr):
    if str(bs.login().error_code)=='0':
        try:
            for s,code in json.loads(sys.argv[3]).items():
                q=bs.query_history_k_data_plus(code,'date,code,close,low,high,volume,amount,adjustflag,tradestatus',
                        start_date=sys.argv[1],end_date=sys.argv[2],frequency='d',adjustflag='3')
                if str(q.error_code)=='0' and q.data:
                    print(json.dumps([s,q.fields,q.data]),file=out,flush=True)
                time.sleep(.25)
        finally:
            bs.logout()
"""
    codes = {s:quote_code(s,'CN')[:2]+'.'+s for s in symbols}
    if not codes or budget <= 1:
        return {}
    try:
        run = subprocess.run([sys.executable, '-B', '-c', job, str(days[0]), str(days[-1]), json.dumps(codes)],
                             stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                             timeout=budget, check=False)
        raw = run.stdout
    except subprocess.TimeoutExpired as exc:
        raw = exc.stdout or b''
    result = {}
    for line in raw.split(b'\n')[:-1]:
        try:
            s, fields, rows = json.loads(line)
            if s in codes:
                result[s] = _bao_series(s, days, fields, rows)
        except ERRORS:
            continue
    return result


def _hk_daily(raw, day):
    """Reuse HKEX's header, currency, section and date checks before reading first-line shares."""
    close_amount = hk_turnover.parse(raw, day)
    if not close_amount:
        return {}
    text = raw[:hk_turnover._STOP.search(raw).start()].decode('latin-1')
    body = hk_turnover.unescape(re.sub(r'<[^>]+>', '', text[hk_turnover._START.search(text).end():]))
    result = {}
    conflict = set()
    previous = None
    for line in body.splitlines():
        if previous:
            detail = hk_turnover._SECOND.fullmatch(line)
            if detail:
                s = previous[1].zfill(5)
                p = float(detail[1].replace(',',''))
                amount = int(detail[2].replace(',',''))
                v = int(previous[2].replace(',',''))
                if close_amount.get(s)==(p,amount) and v>0:
                    if s in result and result[s]!=(p,v):
                        conflict.add(s)
                    result[s] = (p,v)
        previous = hk_turnover._FIRST.fullmatch(line) if ' HKD ' in line else None
    return {s:x for s,x in result.items() if s not in conflict}


def _hk_get(day, timeout):
    with requests.get(hk_turnover.URL.format(day), stream=True, timeout=timeout) as resp:
        resp.raise_for_status()
        raw = bytearray()
        for chunk in resp.iter_content(65536):
            start = max(0,len(raw)-128)
            raw.extend(chunk)
            if len(raw)>hk_turnover._LIMIT:
                break
            if hk_turnover._STOP.search(raw,start):
                return _hk_daily(bytes(raw),day)
    return {}


def _sina_series(text, days, quote):
    # The anonymous endpoint does not echo a code. Require both Tencent closes and shares.
    if not closed_quote(quote,'CN',days[-1]) or quote.get('provider')!='Tencent':
        return {}
    key = 'var data=('
    if text.count(key)!=1 or not text.rstrip().endswith(');'):
        return {}
    out = {}
    for row in json.loads(text.split(key,1)[1].rstrip()[:-2]):
        d = date.fromisoformat(row['day'])
        if d not in days:
            continue
        if d in out:
            raise ValueError('duplicate bar')
        out[d]=_bar(row['close'],row['volume'],row['low'],row['high'])
    p,v = out[days[-1]]
    if (not session_amounts.same_close(p,quote['price']) or
            not session_amounts.same_close(out[days[-2]][0],quote['prev_close']) or
            not math.isclose(v,quote['volume'],rel_tol=.001,abs_tol=50)):
        return {}
    return out


def _ticker(m,s):
    return s[-4:]+'.HK' if m=='HK' else s.replace('.','-')


def _chart(m, s, x, days):
    meta = x['meta']
    tz = ZoneInfo('Asia/Hong_Kong' if m=='HK' else 'America/New_York')
    if (m=='HK' and not s.startswith('0')):
        raise ValueError('unsupported HK ticker')
    if (meta['symbol']!=_ticker(m,s) or meta['currency']!=('HKD' if m=='HK' else 'USD')
            or meta['instrumentType']!='EQUITY' or meta['exchangeTimezoneName']!=tz.key):
        raise ValueError('wrong listing, venue or type')
    def local(t):
        return datetime.fromtimestamp(t,tz).date()
    q = x['indicators']['quote'][0]
    bars = {}
    for timestamp,p,v,a,b in zip(x['timestamp'], q['close'], q['volume'], q['low'], q['high'], strict=True):
        d = local(timestamp)
        if d not in days or None in (p,v,a,b) or not v:
            continue
        if d in bars:
            raise ValueError('duplicate bar')
        bars[d] = _bar(p,v,a,b)
    splits = {local(r['date']) for r in (x.get('events',{}).get('splits') or {}).values()}
    return bars, splits


def _agree(m, p, q):
    # US primary quotes can be rounded to two decimals, e.g. 8.285 vs 8.29.
    return (math.isclose(p,q,abs_tol=.0001,rel_tol=2e-6) or
            (m=='US' and round(p,2)==p and abs(p-q)<=.00501))


def _jump_days(days, bars):
    return [(a,b) for a,b in zip(days,days[1:]) if a in bars and b in bars
            and not .55<bars[b][0]/bars[a][0]<1.8]


def _supplement(m,s,days,primary,chart):
    """Never take split-scaled volumes or pre-split prices from the Yahoo series."""
    end=days[-1]
    bars,splits = _chart(m,s,chart,days)
    split_dates = {d for d in splits if days[0]<d<=end}
    if m=='US' and not split_dates:
        overlap = set(primary)&set(bars)&set(days)
        if (end not in overlap or len(overlap)<3 or
            not all(_agree(m,primary[d][0],bars[d][0]) for d in overlap) or
            sum(math.isclose(primary[d][1],bars[d][1],rel_tol=.001,abs_tol=51) for d in overlap)<3):
            return {}, False, False
        prices = {**bars,**primary}
    else:
        prices = primary
    jumps = _jump_days(days,prices)
    confirmed = bool(jumps) and not split_dates and all(
        d in bars and d in primary and _agree(m,primary[d][0],bars[d][0])
        for pair in jumps for d in pair)
    if jumps and not confirmed and any(b not in split_dates for a,b in jumps):
        return {},False,False
    return prices,confirmed,bool(split_dates)


def _series_from_cash(cash, symbol, days):
    return {d:_bar(row[0],row[4]) for d in days if (row:=cash.get((symbol,str(d))))}


def _pack(symbol,days,bars,sources,confirmed=False,split=False):
    """A shorter suffix is preferable to closing a hole with a zero or stale price."""
    window = []
    for d in reversed(days):
        if d not in bars:
            break
        window.append(_bar(*bars[d]))
    if len(window)<BARS:
        return None
    if not (confirmed or split) and _jump_days(days[-len(window):],bars):
        return None
    px,vol = zip(*reversed(window))
    return dict(symbol=symbol,name=symbol,prices=list(px),volume=list(vol),source=sorted(set(sources)),
                coverage='price_volume_only',price_basis='unadjusted',session_date=str(days[-1]),
                raw_jump_confirmed=confirmed,split=split)


def _get_chart(m, s, timeout):
    response=requests.get(Y_URL+_ticker(m,s),params={'range':'3mo','interval':'1d','events':'div,splits'},
                          headers={'User-Agent':'Mozilla/5.0'},timeout=timeout)
    response.raise_for_status()
    return response.json()['chart']['result'][0]


def _primary(m,s,cash,days,cache):
    if m=='US':
        return _series_from_cash(cash,s,days)
    bars = {}
    for d in days:
        value = cache.get(str(d),{}).get(s)
        if not value:
            continue
        try:
            if m=='CN' and value[2] not in (SINA,BAO,TENCENT):
                continue
            p,v = _bar(*value[:2])
        except ERRORS:
            continue
        anchor=cash.get((s,str(d)))
        if anchor and not _agree(m,anchor[0],p):
            continue
        bars[d]=p,v
    return bars


def paths(root, m, end, symbols, *, online=False, budget=24, limit=32):
    """Only the scheduled writer may pull sources. Offline reads never mutate the cache."""
    if m not in ('CN','HK','US') or not symbols:
        return {}
    syms = [s for s in dict.fromkeys(symbols) if equity(s,'',m)]
    days = sessions(m,end,BARS)
    if not syms or days[-1]!=end:
        return {}
    cash=(us_turnover.lookup(root,days,syms,with_shares=True) if m=='US'
          else session_amounts.lookup(root,m,days,syms))
    folder = _folder(root)
    path = folder/f'{m}.{end}.v1.json.gz'
    cache = _load(path,m,end)
    deadline=time.monotonic()+budget
    online = online and limit>0 and budget>0 and endpoint(m,datetime.now(timezone.utc))==end
    if online and not cache and m in ('CN','HK'):
        previous = _load(folder/f'{m}.{days[-2]}.v1.json.gz',m,days[-2])
        cache={str(d):previous[str(d)] for d in days[:-1] if str(d) in previous}
    checks=cache.setdefault('checks',{})
    calls=0
    dirty=False
    def remaining():
        return deadline-time.monotonic()
    def request(fn,*args):
        nonlocal calls
        if not online or calls>=limit or remaining()<1.3:
            return None
        if calls:
            time.sleep(.42)
        calls+=1
        try:
            return fn(*args,min(8,max(1,remaining())))
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code in (401,403,429,501):
                calls=limit
        except ERRORS:
            pass
        return None
    if m=='HK' and online:
        for d in reversed(days):
            if not cache.get(str(d)):
                found=request(_hk_get,d)
                if found:
                    cache[str(d)]=found
                    dirty=True
    if m=='CN' and online:
        todo = [s for s in syms if len(_primary(m,s,cash,days,cache))<BARS]
        # Warm paths only need a single batch of new end-of-day quotes. The
        # previous close must match exactly. On corporate actions refetch the
        # whole raw window instead of mixing day-to-day price conventions.
        q={}
        if todo:
            from modules.ingestion.tencent_quote import fetch_quotes
            try:
                q=fetch_quotes(todo[:100],'CN',timeout=5)
                calls+=1
            except requests.RequestException:
                q={}
        for s in todo:
            prior=cache.get(str(days[-2]),{}).get(s)
            quote=q.get(s,{})
            if not prior or not closed_quote(quote,'CN',end):
                continue
            if (quote.get('provider')!='Tencent' or quote.get('symbol')!=s
                    or not session_amounts.same_close(prior[0],quote.get('prev_close'))):
                continue
            try:
                p,v=_bar(quote['price'],quote['volume'])
            except ERRORS:
                continue
            cache.setdefault(str(end),{}).setdefault(s,[p,v,TENCENT])
            dirty=True
        todo=[s for s in todo if len(_primary(m,s,cash,days,cache))<BARS]
        bj=[s for s in todo if s.startswith(('92','4','8'))]
        if bj:
            def fetch_cn(s,quote,timeout):
                params={'symbol':quote_code(s,'CN'),'scale':240,'ma':'no','datalen':60}
                response=requests.get(CN_URL,params=params,timeout=timeout)
                response.raise_for_status()
                return _sina_series(response.text,days,quote)
            for s in bj:
                if q.get(s,{}).get('symbol')!=s:
                    continue
                bars=request(fetch_cn,s,q[s])
                for d,(p,v) in (bars or {}).items():
                    cache.setdefault(str(d),{})[s]=[p,v,SINA]
                    dirty=True
        todo=[s for s in todo if s not in bj][:max(0,limit-calls)]
        if todo and remaining()>1:
            for s,bars in _bao_batch(todo,days,remaining()).items():
                for d,(p,v) in bars.items():
                    cache.setdefault(str(d),{})[s]=[p,v,BAO]
                    dirty=True
    out={}
    for s in syms:
        try:
            bars=_primary(m,s,cash,days,cache)
            if m=='US':
                src=[cash[s,str(d)][2] for d in bars]
            else:
                src=[cache[str(d)][s][2] if m=='CN' else HKEX for d in bars]
            confirmed=split=False
            if m in ('US','HK') and (_jump_days(days,bars) or (m=='US' and len(bars)<BARS)):
                chart=checks.get(s)
                if not chart:
                    chart=request(_get_chart,m,s)
                if chart:
                    raw=bars
                    bars,confirmed,split=_supplement(m,s,days,raw,chart)
                    if bars:
                        src.append(YAHOO if m=='US' else Y_CHECK)
                        if online and s not in checks:
                            checks[s]=chart
                            dirty=True
            row=_pack(s,days,bars,src,confirmed,split)
            if row:
                out[s]=row
        except ERRORS as exc:
            LOG.debug('Skipping unverifiable %s follow history (%s)',m,type(exc).__name__)
    if online and dirty and endpoint(m,datetime.now(timezone.utc))==end:
        try:
            _save(path,m,end,cache)
        except OSError as exc:
            LOG.warning('Follow source cache write unavailable (%s)',type(exc).__name__)
    return out
