"""Fill US history gaps from observed daily closes, never a current price or amount."""
from collections import Counter
from datetime import date, datetime, timezone
from functools import lru_cache
import json
import math
import time

import requests

from modules.market_sessions import NY, us_close_at, us_last_completed, us_is_session
from modules.monitor.long_window import ticker
from modules.monitor.market_board import period_base
from modules.monitor.slow_trend import equity, sessions

PROVIDERS=('Tencent US daily','Yahoo US daily')


@lru_cache(maxsize=8)
def calendar(end):
    return {str(d):d for d in sessions('US',end,60)}


def _path(root):
    return root/'data/market_evidence/US.windows.json'


def read(root):
    try:
        rows=json.loads(_path(root).read_text())
        return rows if isinstance(rows,dict) else {}
    except (OSError, ValueError):
        return {}


def save(root,rows):
    path=_path(root)
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_suffix('.tmp')
    tmp.write_text(json.dumps(rows,allow_nan=False,separators=(',',':'),sort_keys=True))
    tmp.replace(path)


def agrees(a,b):
    return all(isinstance(x,(float,int)) and not isinstance(x,bool) and math.isfinite(x)
               and x>0 for x in (a,b)) and math.isclose(a,b,rel_tol=.0001,abs_tol=.0011)


def _series(symbol,raw,days):
    if 'chart' in raw:
        chart=raw['chart']
        meta=chart['meta']
        if (meta['symbol']!=ticker('US',symbol) or meta['instrumentType']!='EQUITY' or
                meta['currency']!='USD' or meta['exchangeTimezoneName']!=NY.key):
            raise ValueError('identity')
        def local(ts):
            return str(datetime.fromtimestamp(ts,NY).date())
        if any(min(days)<local(s['date'])<=max(days)
               for s in (chart.get('events',{}).get('splits') or {}).values()):
            raise ValueError('split')
        q=chart['indicators']['quote'][0]
        return PROVIDERS[1],zip(map(local,chart['timestamp']),q['close'],q['low'],q['high'],strict=True)
    if raw['code'] not in {symbol+'.'+v for v in ('OQ','N','AM')}:
        raise ValueError('identity')
    return PROVIDERS[0],((r[0],r[2],r[4],r[3]) for r in raw['bars'])


def normalize(symbol,raw,primary,end):
    """A late backfill must agree with at least three primary closes incl. latest."""
    checked=datetime.fromisoformat(raw['stamp'])
    if checked.tzinfo is None or us_last_completed(checked)!=end:
        raise ValueError('unclosed')
    days=calendar(end)
    provider,bars=_series(symbol,raw,days)
    prices={}
    for key,price,low,high in bars:
        if key not in days or None in (price,low,high):
            continue
        price,low,high=map(float,(price,low,high))
        if key in prices or not 0<low<=price<=high or not math.isfinite(high):
            raise ValueError('bad OHLC')
        prices[key]=price
    if str(end) not in prices or not primary.get(end,(None,))[0]:
        raise ValueError('missing end')
    # Do not bridge a suspected split, bad close or an unconfirmed identity.
    prev=None
    n=0
    for key in sorted(prices):
        price=prices[key]
        if prev and not .52<price/prev<1.9:
            raise ValueError('jump')
        prev=price
        old=primary.get(days[key])
        if old and old[0]:
            if not agrees(price,old[0]):
                raise ValueError('overlap conflict')
            n+=1
    if n<3:
        raise ValueError('insufficient overlap')
    return dict(source=provider,checked_at=raw['stamp'],end=str(end),matches=n,prices=prices)


def overlay(root,panel,end,cutoff,quality):
    raw=read(root)
    if not raw:
        return
    days=calendar(end)
    cutoff=cutoff or datetime.now(timezone.utc)
    if cutoff.tzinfo is None or not us_is_session(end) or cutoff<us_close_at(end):
        return
    for s,row in raw.items():
        bars=panel.get(s)
        if not bars or not bars.get(end,(None,))[0] or bars[end][2]<=0:
            continue
        try:
            if not row.get('source'):
                continue
            stamp=datetime.fromisoformat(row['checked_at'])
            last=date.fromisoformat(row['end'])
            if (last>end or stamp>cutoff or us_last_completed(stamp)!=last or row['source'] not in PROVIDERS
                    or (end-last).days>35 or row['matches']<3):
                continue
            additions={}
            common=0
            for key,price in row['prices'].items():
                d=days.get(key)
                if not d or d>last or not agrees(price,price):
                    continue
                if d in bars:
                    if bars[d][0] and bars[d][2]>0:
                        if not agrees(price,bars[d][0]):
                            raise ValueError('changed primary')
                        common+=1
                elif d<end:
                    additions[d]=(price,None,0,row['source'])
            if common>=3 and additions:
                bars.update(additions)
                quality['us_window_added_bars']+=len(additions)
        except (KeyError,TypeError,ValueError,AttributeError):
            quality['us_window_rejected']+=1


def refresh(root,end,limit=24):
    """Run after publishing. Never block a board on a secondary vendor."""
    from modules.monitor.market_board import load_panel
    panel,_,names,*_=load_panel(root,'US',end,use_us_window=False)
    base=period_base('US',end,30)
    prior=period_base('US',base,30)
    raw=read(root)
    live={s:r for s,r in raw.items() if s in panel and r.get('end','')>=min(calendar(end))}
    window=calendar(end).values()
    need=[s for s,v in panel.items() if v.get(end,[None])[0] and equity(s,names.get(s,''),'US')
          and (prior not in v or base not in v)
          and sum(1 for d in window if d in v and v[d][0] and v[d][2]>0)>=3]
    attempted={s:r.get('attempt','') for s,r in live.items()}
    need.sort(key=lambda s:(attempted.get(s,''),base not in panel[s],s))
    count=Counter()
    expires=time.monotonic()+40
    for s in need:
        if count['requested']>=limit or time.monotonic()>=expires:
            break
        old=live.get(s,{})
        if (old.get('attempt')==str(end) or (old.get('source') and
                (end-date.fromisoformat(old['end'])).days<21 and
                all(str(d) in old['prices'] or d in panel[s] for d in (base,prior)))):
            continue
        count['requested']+=1
        try:
            time.sleep(.65)
            r=requests.get('https://query1.finance.yahoo.com/v8/finance/chart/'+ticker('US',s),
                params={'range':'1y','interval':'1d','events':'div,splits'},
                headers={'User-Agent':'Mozilla/5.0'},timeout=(3,6))
            if r.status_code in (401,403,429,501):
                count['stopped']+=1
                break
            r.raise_for_status()
            body=dict(stamp=datetime.now(timezone.utc).isoformat(),chart=r.json()['chart']['result'][0])
            old=normalize(s,body,panel[s],end)
            count['accepted']+=1
        except (requests.RequestException,KeyError,IndexError,ValueError,TypeError,OverflowError):
            count['rejected']+=1
        live[s]=dict(old,attempt=str(end),end=old.get('end',str(end)))
    if count['requested']:
        save(root,live)
    return dict(count)
