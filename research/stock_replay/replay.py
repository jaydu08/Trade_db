"""Time-split diagnostics on dated public bars, never a live trading backtest."""
from __future__ import annotations
import argparse
import csv
import gzip
import hashlib
from functools import lru_cache
import json
import math
import re
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import mean, median
from zoneinfo import ZoneInfo


# Fixed audit range. No inferred exchange calendar outside this window.
CLOSED = {
    'CN': {'09-25', '10-01', '10-02', '10-05', '10-06', '10-07'},
    'HK': {'07-01', '10-01', '10-19', '12-25'},
    'US': {'07-03', '09-07', '11-26', '12-25'},
}
BJ = ZoneInfo('Asia/Shanghai')
NY = ZoneInfo('America/New_York')
FIRST, LAST = date(2026,6,29), date(2026,12,25)
SPLIT = date(2026,11,16)
METHODS = ('momentum','steady','risk_scaled','avoid_jump')
TRUST = {'trend_pool_history_backfill':1,'trend_pool_refresh_eod':2,'daily_hot':3,
         'heatmap':4,'agent_us_verified_close':5,'scan_eod':6}


def sessions(m):
    days = (FIRST+timedelta(k) for k in range((LAST-FIRST).days+1))
    return [d for d in days if d.weekday()<5 and d.strftime('%m-%d') not in CLOSED[m]]


def session(m, archive, source):
    # US EOD ledger keys are next calendar day, already-dated provider histories are not.
    if m=='US' and source not in ('trend_pool_history_backfill','scan_eod'):
        return archive - timedelta(days=1)
    return archive


@lru_cache(None)
def market_close(m,d):
    if m=='US':
        hour = 13 if str(d) in ('2026-11-27','2026-12-24') else 16
        return datetime(d.year,d.month,d.day,hour,tzinfo=NY).astimezone(BJ)
    hour = 15 if m=='CN' else 12 if str(d)=='2026-12-24' else 16
    return datetime(d.year,d.month,d.day,hour,tzinfo=BJ)


@lru_cache(None)
def cutoff(m,d):
    # A decision may use only observations available by 21:00 Beijing,
    # US observations often arrive on the next Asian business day,
    # e.g. Friday closes recorded on Monday. Stop before the next NY open.
    if m=='US':
        d+=timedelta(days=1)
        while d.weekday()>=5 or d.strftime('%m-%d') in CLOSED[m]:
            d+=timedelta(days=1)
    return datetime(d.year,d.month,d.day,21,tzinfo=BJ)


def read(path):
    markets={m:defaultdict(list) for m in CLOSED}
    stats={m:Counter() for m in CLOSED}
    dates={m:set(sessions(m)) for m in CLOSED}
    with gzip.open(path,'rt',encoding='utf8') as f:
        for m,raw,symbol,name,price,source,updated in csv.reader(f):
            if source not in TRUST or not updated or m not in markets:
                continue
            d=session(m,date.fromisoformat(raw),source)
            if d not in dates[m]:
                stats[m]['invalid_session_rows']+=1
                continue
            ts=datetime.fromisoformat(updated)
            if ts.tzinfo is None:
                ts=ts.replace(tzinfo=timezone.utc)
            ts=ts.astimezone(BJ)
            key=re.sub('^(105|106|107)[.]','',symbol).upper() if m=='US' else symbol
            val=float(price)
            if not math.isfinite(val) or val<=0:
                continue
            if m=='HK' and key.isdigit() and 7000<=int(key)<8000:
                continue
            if re.search(r'ETF|ETN|基金|两倍|反向|PROSHARES|DIREXION',name,re.I):
                continue
            if ts < market_close(m,d):
                stats[m]['before_session_close']+=1
                continue
            stats[m]['rows']+=1
            if ts>cutoff(m,d):
                stats[m]['after_session_cutoff']+=1
            markets[m][d].append((key,val,ts,source))
    return markets,stats


def at(rows,clock):
    # No retrospectively repaired bars or winner-conditioned universe membership.
    chosen={}
    for key,val,ts,source in rows:
        if ts<=clock and source!='trend_pool_history_backfill':
            current=chosen.get(key)
            if current is None or TRUST[source]>current[0]:
                chosen[key]=(TRUST[source],val)
            elif TRUST[source]==current[0] and current[1]!=val:
                chosen[key]=(current[0],None)
    return {k:v for k,(_,v) in chosen.items() if v is not None}


def measure(p):
    if len(p)!=21 or min(p)<=0:
        return None
    ratios=[v/u for u,v in zip(p,p[1:])]
    if min(ratios)<=.55 or max(ratios)>=1.8:
        return None
    r=[math.log(v) for v in ratios]
    strength=sum(r)
    continuity=sum((x>0)-(x<0) for x in r)/20
    rms=math.sqrt(mean(x*x for x in r))
    concentration=max(r)/sum(max(x,0) for x in r) if max(r)>0 else 1
    return (strength,continuity,rms,concentration)


def scores(values):
    def rank(i):
        levels=sorted(set(x[i] for x in values.values()))
        count=Counter(x[i] for x in values.values())
        result={}
        accum=0
        for x in levels:
            result[x]=(accum+.5*count[x])/len(values)
            accum+=count[x]
        return result
    qr=[rank(i) for i in range(4)]
    result={}
    for key,x in values.items():
        s,c,v,j=[qr[i][z] for i,z in enumerate(x)]
        result[key]=(s, .7*s+.3*c, .7*s+.3*(1-v), .7*s+.3*(1-j))
    return result


def period(m,bars):
    ds=sessions(m)
    bydate=[at(bars[d],cutoff(m,d)) for d in ds]
    summary=Counter()
    observations=[]
    # Estimate same-session availability before considering future outcomes.
    for t in range(20,len(ds)-6):
        featured={}
        lookback = bydate[t-20:t+1]
        for s in bydate[t]:
            p=[b.get(s) for b in lookback]
            if None in p:
                continue
            a=measure(p)
            if a is not None:
                featured[s]=a
        summary['dates']+=1
        summary['full_21bars_candidates']+=len(featured)
        if t>=59:
            summary['strict_full_60bars_candidates']+=sum(all(s in b for b in bydate[t-59:t+1]) for s in featured)
            summary['dates_60']+=1
        phase='dev' if ds[t+6]<SPLIT else 'holdout' if ds[t]>=SPLIT else 'purged'
        if phase=='purged' or len(featured)<8:
            summary['excluded_'+('boundary' if phase=='purged' else 'sparse')]+=1
            continue
        lookup=scores(featured)
        # Ranking cannot inspect future availability.
        pick={name:sorted(featured,key=lambda s:(-lookup[s][i],s))[:3] for i,name in enumerate(METHODS)}
        fwd={}
        for s in featured:
            a,b=bydate[t+1].get(s),bydate[t+6].get(s)
            if a and b:
                fwd[s]=100*(b/a-1)
        summary['formed_dates']+=1
        if len(featured)>=20:
            summary['sensitivity_broad_dates']+=1
            picks5=[sorted(featured,key=lambda s:(-lookup[s][i],s))[:5] for i in range(len(METHODS))]
            if len(fwd)>=.8*len(featured) and all(set(b).issubset(fwd) for b in picks5):
                summary['sensitivity_broad_complete_dates']+=1
        if len(fwd)<.8*len(featured) or any(not set(b).issubset(fwd) for b in pick.values()):
            summary['outcome_incomplete']+=1
            continue
        base=mean(fwd.values())
        observations.append(dict(phase=phase,signal=str(ds[t]),entry=str(ds[t+1]),exit=str(ds[t+6]),
            n=len(featured),observed=len(fwd),benchmark=round(base,6),
            excess_pp={name:round(mean(fwd[s] for s in batch)-base,6) for name,batch in pick.items()}))
    result={}
    for phase in ('dev','holdout'):
        rows=[row for row in observations if row['phase']==phase]
        independent=[]
        for row in rows:
            if not independent or row['entry']>=independent[-1]['exit']:
                independent.append(row)
        def agg(series):
            return {method:dict(mean_excess_pp=round(mean(r['excess_pp'][method] for r in series),4),
                                median_excess_pp=round(median(r['excess_pp'][method] for r in series),4),
                                positive_days=sum(r['excess_pp'][method]>0 for r in series)) for method in METHODS} if series else {}
        result[phase]=dict(days=len(rows),non_overlapping_days=len(independent),all_dates=agg(rows),
                           non_overlapping=agg(independent))
    summary.setdefault('sensitivity_broad_complete_dates',0)
    summary.setdefault('sensitivity_broad_dates',0)
    return dict(coverage=dict(summary),phases=result,observations=observations)


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('input',type=Path)
    ap.add_argument('--out',type=Path,default=Path('replay_result.json'))
    ap.add_argument('--summary',action='store_true',help='Exclude dated observations')
    args=ap.parse_args()
    markets,stats=read(args.input)
    data=dict(start=str(FIRST),through=str(LAST),holdout_from=str(SPLIT),input_sha256=hashlib.sha256(args.input.read_bytes()).hexdigest(),
              protocol='diagnostic_only: dated close panel, no historical cap or point-in-time liquidity, not live rules; common complete top 3 outcome dates only',
              markets={m:{'input':dict(stats[m]),**period(m,b)} for m,b in markets.items()})
    if args.summary:
        for market in data['markets'].values():
            market.pop('observations',None)
    args.out.write_text(json.dumps(data,indent=2,allow_nan=False)+'\n')
    for m,r in data['markets'].items():
        print(m,r['input'],r['coverage'])
        for k,s in r['phases'].items():
            print(k,s['days'],s['non_overlapping_days'],[(name,v['mean_excess_pp']) for name,v in s['all_dates'].items()])

if __name__=='__main__':
    main()
