"""Close-only research signals. No network, no position or account inputs."""
from collections import defaultdict
from modules.monitor.adjusted_ranking import prices as chart
from math import log, sqrt, fsum
from statistics import median, mean
from bisect import bisect_left, bisect_right

TAGS = ('趋势启动','趋势回调','独立走强','独立走弱','启动观察','突破确认','回调转强','持续独强','趋势破坏','突破失败','放量滞涨','加速过热','行业退潮')


def robust_path(prices, base):
    gains=[y/x for x,y in zip(prices[base:],prices[base+1:])]
    best=max(gains)
    return dict(best_day_pct=100*(best-1),
                ex_best_pct=100*(prices[-1]/prices[base]/best-1),
                positive_weeks=sum(prices[i]>prices[i-5] for i in range(len(prices)-1,len(prices)-21,-5)))


def leave_out(sorted_col, value):
    """Median of the other members, also when observations tie."""
    n=len(sorted_col)-1
    i=bisect_left(sorted_col,value)
    a,b=(n-1)//2,n//2
    return (sorted_col[a+(i<=a)]+sorted_col[b+(i<=b)])/2


def residual(asset, market, industry):
    """OLS on the preceding 54 daily log returns. Last five sessions are held out."""
    n=len(asset)-5
    if n<40 or len(market)!=n+5 or len(industry)!=n+5:
        return None
    def centered(series):
        average=mean(series[:n])
        return [r-average for r in series]
    y,x,z=map(centered,(asset,market,industry))
    def dot(a,b):
        return fsum(i*j for i,j in zip(a[:n],b[:n]))
    xx,xz,zz=dot(x,x),dot(x,z),dot(z,z)
    det=xx*zz-xz*xz
    if min(xx,zz)<1e-10 or det<1e-4*xx*zz:
        return None
    b=(dot(y,x)*zz-dot(y,z)*xz)/det
    c=(dot(y,z)*xx-dot(y,x)*xz)/det
    e=[a-b*i-c*j for a,i,j in zip(y,x,z)]
    sigma=sqrt(dot(e,e)/(n-3))
    if sigma<1e-5:
        return None
    return sum(e[n:])/(sqrt(5)*sigma)


def scan(data, rows):
    """Independently scan the validated pool, including names outside the slow ranking."""
    bars={a['symbol']:a for a in data['rows']}
    moves={}
    groups=defaultdict(list)
    for r in rows:
        s=r['symbol']
        p=chart(bars[s])
        v=bars[s]['volume']
        r['return_5s']=100*(p[-1]/p[-6]-1)
        r['previous_5s']=100*(p[-6]/p[-11]-1)
        r['prior_40s']=100*(p[-6]/p[-46]-1)
        r['breakout']=p[-1]>max(p[-21:-1])
        typical=median(v[-25:-5])
        r['turnover_5v20']=median(v[-5:])/typical if typical and v[-1]>0 and not bars[s].get('volume_break') else None
        moves[s]=[log(y/x) for x,y in zip(p,p[1:])]
        if r.get('sector'):
            groups[r['sector']].append(moves[s])
    market=[sorted(t) for t in zip(*moves.values())]
    peer={k:[sorted(t) for t in zip(*v)] for k,v in groups.items() if len(v)>=6}
    keys=('return_5s','previous_5s','return_60d','liquidity')
    values={k:sorted(r[k] for r in rows) for k in keys}
    def pct(k,v):
        return 50*(bisect_left(values[k],v)+bisect_right(values[k],v))/len(rows)
    out=[]
    for r in rows:
        s=r['symbol']
        change=r['return_5s']
        vol=r['turnover_5v20']
        rs=pct('return_5s',change)
        delta=rs-pct('previous_5s',r['previous_5s'])
        tags=[]
        z=None
        industry=peer.get(r['sector'])
        if industry:
            x=moves[s]
            z=residual(x,[leave_out(col,a) for col,a in zip(market,x)],
                       [leave_out(col,a) for col,a in zip(industry,x)])
        r.update(relative_rank_change_pp=round(delta,2),residual_z=round(z,2) if z is not None else None,tags=tags)
        if pct('liquidity',r['liquidity'])<20 or not vol:
            continue
        if (rs>=80 and delta>=25 and change>0 and abs(r['prior_40s'])<=15
                and vol>=1.2 and r['breakout']):
            tags.append('趋势启动')
        if (pct('return_60d',r['return_60d'])>=70 and r['return_60d']>0
                and -15<=r['high_gap_pct']<=-4 and change<0 and vol<1 and r['ma_gap_pct']>0):
            tags.append('趋势回调')
        if z is not None and abs(z)>=2 and z*change>0:
            tags.append('独立走强' if z>0 else '独立走弱')
        if tags:
            out.append(dict(symbol=s,name=r['name'][:64],price=r['price'],sector=r['sector'],
                            return_20d=round(r['return_20d'],2),return_60d=round(r['return_60d'],2),
                            return_5s=round(change,2),relative_rank_change_pp=round(delta,1),
                            volume_ratio=round(vol,2),high_gap_pct=round(r['high_gap_pct'],2),
                            residual_z=r['residual_z'],tags=tags))
    return sorted(out,key=lambda r:(-abs(r['residual_z'] or 0),-abs(r['relative_rank_change_pp']),r['symbol']))


def recent(folder,data,history=20):
    """Compare only to earlier observed same-version sessions. Never infer newness after a gap."""
    import gzip
    import json
    from datetime import date
    from modules.monitor.slow_trend import VERSION, sessions
    d=date.fromisoformat(data['session_date'])
    m=data['market']
    prev=sessions(m,d,history+1)[:-1]
    current={r['symbol']:r for r in data['rows']}
    seen=defaultdict(list)
    observed=[]
    previous={}
    prior_risks={}
    cooldown=defaultdict(set)
    shown={}
    covered=defaultdict(int)
    for day in prev:
        path=folder/'research'/m/f'{day}.{VERSION}.json.gz'
        if not path.is_file():
            continue
        from modules.monitor.forward_book import _read
        book=_read(path)
        old=book['data']
        if old['session_date']!=str(day) or old['market']!=m or book['version']!=VERSION:
            continue
        observed.append(str(day))
        if day==prev[-1]:
            prior_risks=old.get('public_follow',{})
            previous=dict.fromkeys(old.get('observed',[]),[])
        if day in prev[-5:]:
            for s in set(old.get('observed',())):
                covered[s]+=1
        for group in ('items','jump','swing'):
            for item in (book.get('publication') or {}).get(group,[]):
                shown[item['symbol']]=str(day)
        for r in old.get('signals',[]):
            if day==prev[-1] and r['symbol'] in previous:
                previous[r['symbol']]=r['tags']
            if day in prev[-5:]:
                cooldown[r['symbol']].update(r['tags'])
            if r['symbol'] in current:
                seen[r['symbol']].append((str(day),r['tags'],r['price']))
    records={}
    for s,items in seen.items():
        day,tags,price=items[-1]
        if data.get('price_basis')=='qfq':
            window=sessions(m,d,60)
            series=chart(current[s])
            if len(series)!=len(window) or date.fromisoformat(day) not in window:
                continue
            price=series[window.index(date.fromisoformat(day))]
        records[s]=dict(last_signal_date=day,last_tags=tags,signal_sessions=len(items),
                        since_last_signal_pct=round(100*(current[s]['prices'][-1]/price-1),2))
    return dict(prior_sessions=observed,lookback_sessions=history,by_symbol=records,previous=previous,
                shown=shown,prior_risks=prior_risks,complete_5s=sorted(s for s,n in covered.items() if n==5),cooldown={s:sorted(t) for s,t in cooldown.items()})
