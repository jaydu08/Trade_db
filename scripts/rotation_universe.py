"""Populate a separate full-list rotation cache, never the signal/alert pool."""
from datetime import date, datetime, timedelta
import fcntl
from functools import lru_cache
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
import sys
import time
from zoneinfo import ZoneInfo

import requests

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from modules.monitor import slow_trend as st

BASE=ROOT/'data/market_evidence/rotation'
MARKETS={'CN':'china','HK':'hongkong','US':'america'}
ZONES={'US':ZoneInfo('America/New_York'),'HK':st.BJT,'CN':st.BJT}
COLUMNS=['name','description','type','typespecs','sector','industry','currency','time','close','volume','is_primary']


def write(path,data):
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_suffix('.tmp')
    tmp.write_text(json.dumps(data,ensure_ascii=False,allow_nan=False,separators=(',',':')))
    tmp.replace(path)


def read(path):
    try:
        return json.loads(path.read_bytes())
    except (OSError,ValueError):
        return {}


def instrument(m,row):
    venue,code=row['s'].split(':',1)
    s,name,kind,spec,sector,industry,currency,ts,close,volume,_=row['d'][:11]
    if s!=code or 'pre-ipo' in (spec or []) or not (kind=='dr' or kind=='stock' and 'common' in (spec or [])):
        return
    if m=='CN':
        if venue not in ('SSE','SZSE') or currency!='CNY' or not re.fullmatch('(00|30|60|68)\\d{4}',s):
            return
    elif m=='HK':
        if venue!='HKEX' or currency!='HKD' or not s.isdigit():
            return
        s=s.zfill(5)
    elif venue not in ('NYSE','NASDAQ','AMEX','CBOE') or currency!='USD' or not re.fullmatch(r'[A-Z0-9]+(?:[.][A-Z0-9]+)?',s):
        return
    return s,dict(venue=venue,name=name,kind=kind,sector=sector,industry=industry,
                  day=str(datetime.fromtimestamp(ts,ZONES[m]).date()) if ts else None,
                  close=close,volume=volume)


def catalog(m):
    r=requests.post('https://scanner.tradingview.com/'+MARKETS[m]+'/scan',
        json={'columns':COLUMNS,'range':[0,20000],
              'filter':[{'left':'type','operation':'in_range','right':['stock','dr']}]},timeout=(4,28))
    r.raise_for_status()
    raw=r.json()
    if len(raw['data'])!=raw['totalCount']:
        raise ValueError('partial directory')
    rows={}
    for x in raw['data']:
        entry=instrument(m,x)
        if entry:
            s,item=entry
            if s in rows:
                raise ValueError('ambiguous ticker '+s)
            rows[s]=item
    if len(rows)<{'CN':4500,'HK':1900,'US':4500}[m]:
        raise ValueError('directory too small')
    with sqlite3.connect(f'file:{ROOT}/data/meta.db?mode=ro',uri=True) as db:
        for s,name in db.execute("SELECT symbol,name FROM asset WHERE market=? AND asset_type='STOCK'",(m,)):
            if m=='CN' and re.fullmatch('92[0-9]{4}',s):
                rows.setdefault(s,dict(name=name,venue='BSE',kind='stock',sector=None,industry=None))
            elif m!='US' and s in rows and name and name!=s:
                rows[s]['name']=name
    from modules.ingestion.rotation_listings import supplement
    try:
        supplement(m,rows)
    except (requests.RequestException,KeyError,TypeError,ValueError,OSError) as exc:
        print(m,'supplemental directory incomplete',type(exc).__name__,flush=True)
    if m=='CN':
        from modules.ingestion.rotation_listings import fill_cn
        fill_cn(rows)
    return rows


@lru_cache(maxsize=2)
def hk_half_sessions(until):
    from modules.ingestion.session_amounts import lookup
    from modules.market_sessions import HK_HALF_DAYS
    symbols=set(read(BASE/'HK/directory.json').get('rows',{}))
    return lookup(ROOT,'HK',{d for d in HK_HALF_DAYS if str(d)<=until},symbols)


def yahoo(session,m,s,until):
    ticker=s.replace('.','-') if m=='US' else s.lstrip('0').zfill(4)+'.HK'
    r=session.get('https://query1.finance.yahoo.com/v8/finance/chart/'+ticker,
        params={'range':'1y','interval':'1d'},timeout=(4,9))
    r.raise_for_status()
    obj=r.json()['chart']['result'][0]
    meta=obj['meta']
    if (meta['symbol'].upper()!=ticker or meta['instrumentType']!='EQUITY' or
        meta['currency']!=('HKD' if m=='HK' else 'USD')):
        raise ValueError('identity')
    q=obj['indicators']['quote'][0]
    adjusted=obj['indicators']['adjclose'][0]['adjclose']
    bars={}
    for ts,c,v,p in zip(obj['timestamp'],q['close'],q['volume'],adjusted,strict=True):
        d=str(datetime.fromtimestamp(ts,ZONES[m]).date())
        traded=bool(v and v>0)
        if m=='HK' and not traded and c and d<=until:
            verified=hk_half_sessions(until).get((s,d))
            if verified and verified[1]>0 and math.isclose(verified[0],c,rel_tol=.00001):
                traded=True
        if d<=until and c and traded and p and min(c,p)>0 and math.isfinite(c+p):
            bars[d]=[c,p]
    return bars,'Yahoo adjusted'


@lru_cache(maxsize=1)
def decoder():
    import py_mini_racer
    from akshare.stock.cons import hk_js_decode
    ctx=py_mini_racer.MiniRacer()
    ctx.eval(hk_js_decode)
    ctx.eval("function recent(payload){ return d(payload).slice(-155); }")
    return ctx


def daily_data(session,m,s):
    if m=='CN':
        code='bj'+s
        url='https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20data=/CN_MarketDataService.getKLineData'
        r=session.get(url,params={'symbol':code,'scale':240,'ma':'no','datalen':155},timeout=(3,8))
        r.raise_for_status()
        return json.loads(r.text.split('var data=(',1)[1].split(');',1)[0])
    url=('https://finance.sina.com.cn/staticdata/us/'+s if m=='US' else
         'https://finance.sina.com.cn/stock/hkstock/'+s+'/klc_kl.js')
    r=session.get(url,timeout=(3,8))
    r.raise_for_status()
    expected=('KLC_K2_' if m=='US' else 'KLC_KL_')+s
    match=re.fullmatch(r'var '+re.escape(expected)+r'="([A-Za-z0-9+/=]+)";\s*(?:/\*[^*]*\*/)?',r.text.strip())
    if len(r.content)>500000 or not match:
        raise ValueError('identity')
    try:
        return decoder().call('recent',match[1],timeout=3000)
    except Exception as e:
        raise ValueError('daily decode') from e


def sina(session,m,s,until):
    from modules.monitor import adjustment_sources as adj
    _,link=adj._identity(m,s)
    r=session.get(adj.URL+link,timeout=(3,6))
    r.raise_for_status()
    now=adj._now()
    record=adj.parse(m,s,adj.session_at(m,now),r.content.decode('utf8'),now)
    if record['factors'][-1][0]>until:
        raise ValueError('corporate action after close')
    time.sleep(.28)
    bars={}
    for row in daily_data(session,m,s):
        day=(row.get('day') or row['date'])[:10]
        if day>until or not row.get('volume') or float(row['volume'])<=0:
            continue
        if day in bars:
            raise ValueError('duplicate date')
        c=float(row['close'])
        adjusted=adj.adjust(record,date.fromisoformat(day),c)
        if adjusted is None:
            continue
        amount=float(row.get('amount') or 0)
        v=float(row['volume'])
        cash=amount if m=='US' and float(row['low'])-.01<=amount/v<=float(row['high'])+.01 and amount>0 else None
        bars[day]=[c,adjusted,cash]
    return bars,'Sina daily qfq'


def bao(session,m,s,until):
    import baostock as bs
    code=('sh.' if s.startswith('6') else 'sz.')+s
    q=bs.query_history_k_data_plus(code,'date,code,close,amount,tradestatus',
        start_date=str(date.fromisoformat(until)-timedelta(days=208)),end_date=until,
        frequency='d',adjustflag='2')
    bars={}
    while q.next():
        d,identity,c,amt,status=q.get_row_data()
        if identity!=code:
            raise ValueError('identity')
        if status=='1' and c and float(c)>0:
            bars[d]=[float(c),float(c),float(amt) if amt else None]
    if q.error_code!='0':
        raise ValueError('baostock')
    return bars,'BaoStock qfq'


def collect(m,session_date,rows,budget,alternate=False):
    folder=BASE/m
    until=str(session_date)
    net=requests.Session()
    net.headers['User-Agent']='Mozilla/5.0'
    if m=='CN' and not alternate:
        import baostock as bs
        if bs.login().error_code!='0':
            raise RuntimeError('BaoStock unavailable')
    failures=success=consecutive=0
    def order(s):
        return (not s.startswith('92') if m=='CN' else False,hashlib.sha256(s.encode()).digest())
    for s in sorted(rows,key=order):
        if time.monotonic()>=budget:
            break
        path=folder/(s+'.json')
        info=rows[s]
        if info.get('day') and info['day']<until:
            continue
        old=read(path)
        if old.get('end')==until and old.get('venue')==info['venue'] and (
                old.get('source') in ('Sina daily qfq','BaoStock qfq') or (m=='US' and old.get('source')=='Yahoo adjusted') or (m=='HK' and old.get('half_checked'))):
            continue
        if not alternate and info['venue']=='BSE':
            continue
        try:
            start=time.monotonic()
            fetch=sina if alternate else bao if m=='CN' else yahoo
            bars,source=fetch(net,m,s,until)
            if not bars or until not in bars:
                failures+=1
                continue
            ref=info.get('close') if info.get('day')==until else None
            if ref and not math.isclose(bars[until][0],ref,rel_tol=.001,abs_tol=.0001):
                failures+=1
                continue
            values={d:round(x[1]*bars[until][0]/bars[until][1],7) for d,x in sorted(bars.items())[-150:]}
            write(path,dict(symbol=s,venue=info['venue'],end=until,source=source,prices=values,half_checked=m=='HK',amounts={d:x[2] for d,x in bars.items() if len(x)>2 and x[2]}))
            success+=1
            consecutive=0
        except requests.HTTPError as e:
            if e.response.status_code in (401,403,429):
                print(m,'provider paused',e.response.status_code,flush=True)
                break
            failures+=1
            consecutive+=1
        except (requests.RequestException,KeyError,ValueError,TypeError,IndexError):
            failures+=1
            consecutive+=1
        finally:
            time.sleep(max(.02,(.95 if alternate else .17 if m=='CN' else 2.0)-(time.monotonic()-start)))
        if consecutive>=12:
            break
    if m=='CN' and not alternate:
        bs.logout()
    print(m,until,'saved',success,'failed',failures,flush=True)


def run(m,budget,mode):
    end=st.endpoint(m,datetime.now(st.BJT))
    folder=BASE/m
    folder.mkdir(parents=True,exist_ok=True)
    with (folder/('bj.lock' if mode=='bj' else 'lock')).open('w') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        path=folder/'directory.json'
        directory=read(path)
        if mode=='bj' and directory.get('end')!=str(end):
            return
        if mode!='bj' and (directory.get('end')!=str(end) or time.time()-directory['checked']>21600):
            try:
                rows=catalog(m)
            except (requests.RequestException,ValueError,KeyError,TypeError,OSError):
                if directory.get('end')!=str(end):
                    raise
                print(m,'using same-session directory',flush=True)
            else:
                directory=dict(end=str(end),rows=rows,checked=time.time())
                write(path,directory)
        print(m,end,len(directory['rows']),flush=True)
        rows=directory['rows']
        if mode=='bj':
            rows={s:x for s,x in rows.items() if x['venue']=='BSE'}
        collect(m,end,rows,budget,mode in ('sina','bj'))


if __name__=='__main__':
    run(sys.argv[1],time.monotonic()+int(sys.argv[2]),sys.argv[3])
