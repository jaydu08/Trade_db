"""Alternative, whole-window CN/HK histories. No network on the display or export path."""
from datetime import date, datetime, timezone
import gzip
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import zlib

import requests

from modules.monitor import adjustment_sources as adj, follow_sources as feeds, long_context as lc

HISTORY = {'CN':'BaoStock raw daily', 'HK':'Sina HK raw daily'}
HK_URL = 'https://finance.sina.com.cn/stock/hkstock/{}/klc_kl.js'
INVALID = (*lc.INVALID, OSError, EOFError, zlib.error, subprocess.SubprocessError)


def _path(root,m,end):
    return Path(root)/'data/market_evidence/long_fallback'/f'{m}.{end}.v1.json.gz'


def _read(root,m,end):
    try:
        with gzip.open(_path(root,m,end),'rt',encoding='utf8') as fp:
            data=json.loads(fp.read(4_000_000))
        if (data['market']==m and data['session_date']==str(end)
                and data['source']==HISTORY[m] and isinstance(data['rows'],dict)):
            return data['rows']
    except INVALID:
        pass
    return {}


def _write(root,m,end,rows):
    path=_path(root,m,end)
    path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    tmp=path.with_suffix(f'.{os.getpid()}.tmp')
    try:
        with gzip.open(tmp,'wt',encoding='utf8') as fp:
            json.dump(dict(market=m,session_date=str(end),source=HISTORY[m],rows=rows),
                      fp,separators=(',',':'),allow_nan=False)
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def _hk_bars(raw, symbol, days):
    # Only pass the data string to the decoder bundled with AKShare.
    # Never evaluate provider JavaScript or use the provider's adjusted field.
    if len(raw)>500_000 or not re.fullmatch(r'[0-9]{5}',symbol):
        raise ValueError('identity')
    match=re.fullmatch(r'var KLC_KL_'+symbol+r'="([A-Za-z0-9+/=]+)";\s*(?:/\*[^*]*\*/)?',raw.strip())
    if not match:
        raise ValueError('invalid HK response')
    from akshare.stock.cons import hk_js_decode
    import py_mini_racer
    ctx=py_mini_racer.MiniRacer()
    ctx.eval(hk_js_decode)
    decoded=ctx.call('d',match[1])
    bars={}
    wanted=set(days)
    for x in decoded:
        day=date.fromisoformat(x['date'][:10])
        if day not in wanted:
            continue
        if day in bars:
            raise ValueError('duplicate HK session')
        bars[day]=feeds._bar(x['close'],x['volume'],x['low'],x['high'])
    return bars


def _hk(symbol,days,budget):
    began=time.monotonic()
    response=requests.get(HK_URL.format(symbol),timeout=min(6.,budget))
    response.raise_for_status()
    if len(response.content)>500_000:
        return {}
    # Isolate the optional decoder and bound its runtime and memory lifetime.
    job="""
from datetime import date
import json,sys
from modules.monitor.long_supplement import _hk_bars
bars=_hk_bars(sys.stdin.read(),sys.argv[1],[date.fromisoformat(d) for d in sys.argv[2:]])
print(json.dumps({str(d):v for d,v in bars.items()}))
"""
    worker=subprocess.run([sys.executable,'-B','-c',job,symbol,*map(str,days)],
                          input=response.content,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
                          cwd=Path(__file__).resolve().parents[2],check=True,
                          timeout=max(.1,budget-(time.monotonic()-began)))
    return {date.fromisoformat(k):v for k,v in json.loads(worker.stdout).items()}


def _describe(m,end,row,entry,record,cutoff):
    if not record or row['symbol']!=entry['symbol'] or record['symbol']!=entry['symbol']:
        raise ValueError('identity')
    checked=datetime.fromisoformat(entry['checked_at'])
    event_time=datetime.fromisoformat(record['checked_at'])
    if (checked.tzinfo is None or checked>cutoff or event_time>cutoff
            or lc._current(m,checked)!=end or record['market']!=m or record['session_date']!=str(end)):
        raise ValueError('observation_cutoff')
    days=lc._days(m,end)
    bars=entry['bars']
    if len(days)!=251 or set(bars)!={str(d) for d in days}:
        raise ValueError('incomplete_window')
    prices=[feeds._bar(*bars[str(d)])[0] for d in days]
    if len(row['prices'])!=60 or any(not lc._matches(x,y) for x,y in zip(prices[-60:],row['prices'])):
        raise ValueError('overlap_conflict')
    points=[[p,adj.adjust(record,d,p)] for d,p in zip(days,prices)]
    if any(not pair[1] for pair in points):
        raise ValueError('incomplete_adjustments')
    stamp=max(checked,event_time).isoformat()
    info=lc._describe(m,row,end,dict(checked_at=stamp,start=str(days[0]),points=points),cutoff)
    info['source']=f"{HISTORY[m]} + {record['source']}"
    return info


def apply(root,data,end,out,cutoff):
    """Only improve an incomplete primary result. Never stitch two vendor series."""
    m=data['market']
    if m not in HISTORY or data.get('session_date')!=str(end):
        return
    rows=_read(root,m,end)
    if not rows:
        return
    records=adj.load(root,m,end,cutoff=cutoff)
    for row in data['rows']:
        s=row['symbol']
        if s not in rows or out.get(s,{}).get('quality')=='ok':
            continue
        try:
            result=_describe(m,end,row,rows[s],records.get(s),cutoff)
            if result['quality']=='ok':
                out[s]=result
        except INVALID:
            continue


def refresh(root,data,end,symbols,*,limit=4,budget=20):
    """Bounded scheduled writer. Only current-session gaps can be filled."""
    m=data['market']
    if (m not in HISTORY or data.get('session_date')!=str(end)
            or lc._current(m,datetime.now(timezone.utc))!=end or budget<=0):
        return 0
    days=lc._days(m,end)
    if len(days)!=251:
        return 0
    rows={r['symbol']:r for r in data['rows']}
    visible=lc.context(root,data,end)
    records=adj.load(root,m,end)
    todo=[s for s in dict.fromkeys(symbols) if s in rows and s in records
          and visible.get(s,{}).get('quality')!='ok' and re.fullmatch(lc.SYMBOL[m],s)][:max(0,limit)]
    if not todo:
        return 0
    deadline=time.monotonic()+budget
    cache=_read(root,m,end)
    bars=feeds._bao_batch(todo,days,budget) if m=='CN' else {}
    count=0
    for s in todo:
        try:
            if m=='HK':
                if time.monotonic()+1>=deadline:
                    break
                time.sleep(.4)
                bars[s]=_hk(s,days,deadline-time.monotonic())
            now=datetime.now(timezone.utc)
            entry=dict(symbol=s,checked_at=now.isoformat(),bars={str(d):b for d,b in bars[s].items()})
            if _describe(m,end,rows[s],entry,records[s],now)['quality']=='ok':
                cache[s]=entry
                count+=1
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code in (401,403,429,501):
                break
        except INVALID:
            continue
    if count:
        _write(root,m,end,cache)
    return count
