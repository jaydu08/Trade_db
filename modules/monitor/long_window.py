"""Bounded secondary source for missing 180-day baselines, separate from production bars."""
from datetime import datetime, timedelta
import json
import math
import re
import time
from zoneinfo import ZoneInfo

import requests

from modules.monitor.market_board import period_base,read_file

LIMIT=60


def ticker(m,s):
    if m=='HK':
        return f'{int(s):04d}.HK'
    if m=='US':
        return s.replace('.','-')
    return s+('.SS' if s.startswith('6') else '.SZ' if s.startswith(('0','3')) else '.BJ')


def validate(m,s,points,end,close):
    meta=points['meta']
    zone={'CN':'Asia/Shanghai','HK':'Asia/Hong_Kong','US':'America/New_York'}[m]
    if (meta['symbol'].upper()!=ticker(m,s) or meta['exchangeTimezoneName']!=zone
            or meta['currency']!={'CN':'CNY','HK':'HKD','US':'USD'}[m]
            or meta.get('instrumentType')!='EQUITY'):
        return None
    tz=ZoneInfo(zone)
    base=period_base(m,end,180)
    def day(ts):
        return datetime.fromtimestamp(ts,tz).date()
    if any(base<day(row['date'])<=end for row in (points.get('events',{}).get('splits') or {}).values()):
        return None
    prices={}
    for ts,p in zip(points['timestamp'],points['indicators']['quote'][0]['close'],strict=True):
        if p and math.isfinite(p) and p>0 and base<=day(ts)<=end:
            prices[str(day(ts))]=p
    if str(base) not in prices or not math.isclose(prices.get(str(end),0),close,rel_tol=.001):
        return None
    return prices


def supplement(folder,m,end,data,limit=LIMIT):
    path=folder/f'{m}.long.json'
    old=read_file(path)
    if old.get('session_date')==str(end) and old.get('complete'):
        return
    # Stop querying once the native retained archive spans the entire period.
    if old.get('started') and (end-datetime.fromisoformat(old['started']).date()).days>=185:
        return
    base=str(period_base(m,end,180))
    usable={}
    attempts=0
    unavailable=False
    for row in sorted(data['rows'],key=lambda r:(-r['amount'],r['symbol'])):
        s=row['symbol']
        if not re.fullmatch(r'[A-Z0-9.]+',s):
            continue
        previous=old.get('rows',{}).get(s,{})
        if base in previous and max(previous)>=str(end-timedelta(days=35)):
            usable[s]=previous
            continue
        if attempts>=limit or unavailable:
            continue
        attempts+=1
        try:
            time.sleep(.5)
            r=requests.get('https://query1.finance.yahoo.com/v8/finance/chart/'+ticker(m,s),
                    params=dict(range='1y',interval='1d',events='splits'),timeout=6,
                    headers={'User-Agent':'Mozilla/5.0'})
            if r.status_code in (403,429,501):
                unavailable=True
                continue
            r.raise_for_status()
            prices=validate(m,s,r.json()['chart']['result'][0],end,row['prices'][-1])
            if prices:
                usable[s]=prices
        except (requests.RequestException,ValueError,IndexError,TypeError,KeyError):
            continue
    print(m,'long window',attempts,len(usable),flush=True)
    if len(usable)<10:
        return
    tmp=path.with_suffix('.new')
    tmp.write_text(json.dumps(dict(rows=usable,session_date=str(end),started=old.get('started',str(end)),complete=True)))
    tmp.replace(path)
