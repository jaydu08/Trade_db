"""Completed-session slow trends. Only the scheduled job performs network I/O."""
import json
import math
import re
import sqlite3
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from statistics import median
from zoneinfo import ZoneInfo

import requests

from modules.monitor.equity_signals import robust_path, scan
from modules.monitor.adjusted_ranking import prices as chart
from modules.ingestion.tencent_quote import fetch_quotes, quote_code, volume_multiplier
from modules.market_sessions import us_ticker
from modules.market_sessions import us_last_completed, us_is_session, us_close_at, HK_HALF_DAYS
from scripts.agent_market_calendar import closed_reason

BJT = ZoneInfo("Asia/Shanghai")
TIERS = {"CN": (3000,800,200,100), "HK": (3000,800,200,100), "US": (2000,500,100,30)}
VERSION = "slow-8"
REVISION = "stages-peer-qfq-2"
FLOORS = ((4,10),(7,15),(10,20),(12,25))


HALF = HK_HALF_DAYS


def trading(m,d):
    return us_is_session(d) if m=='US' else not closed_reason(m,d)


def endpoint(m, now):
    if m == 'US':
        return us_last_completed(now)
    local = now.astimezone(BJT)
    d = local.date()
    close = 15*60 if m == 'CN' else (12 if d in HALF else 16)*60+10
    if local.hour*60+local.minute < close:
        d -= timedelta(days=1)
    while not trading(m,d):
        d -= timedelta(days=1)
    return d


def sessions(m, end, n):
    out = []
    while len(out) < n:
        if trading(m,end):
            out.append(end)
        end -= timedelta(days=1)
    return out[::-1]


def canonical(s, m):
    return us_ticker(s) if m == 'US' else s.zfill(5) if m=='HK' and s.isdigit() else s


def universe(root, m, end):
    from modules.monitor.trend_service import TrendService
    symbols = {}
    for collect in (TrendService._baseline_seed_items, TrendService._watchlist_seed_items, TrendService._paper_trade_seed_items):
        for it in collect().get(m, []):
            symbols[canonical(it['symbol'],m)] = it.get('name') or ''
    with closing(sqlite3.connect(f'file:{root}/data/ledger.db?mode=ro',uri=True)) as db:
        for table, col in [('trendseedpool','date'),('dailyrank','amount'),('trenddailybar','amount')]:
            for s,name in db.execute(f'SELECT symbol,name FROM {table} WHERE market=? AND date BETWEEN ? AND ? ORDER BY {col} DESC,symbol',
                                     (m,end-timedelta(days=90),end)):
                symbols.setdefault(canonical(s,m),name or '')
    industries = {}
    with closing(sqlite3.connect(f'file:{root}/data/meta.db?mode=ro',uri=True)) as db:
        for s,name,sector in db.execute('SELECT a.symbol,a.name,i.name FROM asset a LEFT JOIN asset_industry_link l ON l.symbol=a.symbol LEFT JOIN industry i ON i.code=l.industry_code WHERE a.market=? ORDER BY l.is_primary DESC,i.code',(m,)):
            code = canonical(s,m)
            if code in symbols:
                if sector:
                    industries.setdefault(code,sector)
                if not symbols[code]:
                    symbols[code] = name
    return symbols, industries


def equity(s, name, m):
    from modules.listed_instruments import resolve
    if resolve(m,s,name):
        return False
    from modules.monitor.global_etf_universe import ASSET_META
    if m == 'HK' and s.isdigit():
        s = s.zfill(5)
    if (s if m=='US' else m+'.'+s) in ASSET_META or (m=='HK' and s in {'03067','03010','03188'}):
        return False
    if m == 'HK' and (not re.fullmatch(r'\d{5}',s) or 7800 <= int(s) < 8000 or s == '09747'):
        return False
    if m == 'CN' and not re.fullmatch(r'[03689]\d{5}',s):
        return False
    if m == 'US' and (not re.fullmatch(r'[A-Z]{1,5}(?:\.[AB])?',s) or s in {'SPY','QQQ','DIA','IWM','VOO','GLD','SLV','SMH','SOXX','TQQQ','SQQQ','SOXL','SOXS','VTI','ARKK','UVXY','VXX','IBIT','TLT','VIX','XLK','XLF','XLE','IVV'}):
        return False
    return not re.search(r'(?<![a-zA-Z])ET[FN](?![a-zA-Z])|基金|牛熊|两倍|反向|PROSHARES|DIREXION|[23]X\b|^\*?ST\b', name, re.I)


def history(m, s):
    code = quote_code(s,m)
    r = requests.get('https://web.ifzq.gtimg.cn/appstock/app/fqkline/get',
                     params={'param':f'{code},day,,,90,'}, timeout=9)
    r.raise_for_status()
    out = {}
    for row in r.json()['data'][code]['day']:
        d = date.fromisoformat(row[0])
        p, v = float(row[2]), float(row[5])
        if d in out or not (math.isfinite(p) and math.isfinite(v) and p > 0 and v >= 0):
            raise ValueError('bad daily bar')
        out[d] = (p,v*volume_multiplier(code,m))
    return out


def us_counters(symbols):
    counters = {}
    for idx in range(0,len(symbols),100):
        batch = symbols[idx:idx+100]
        try:
            r = requests.get('https://qt.gtimg.cn/q='+','.join('us'+s for s in batch),timeout=10)
            r.raise_for_status()
            for line in r.content.decode('gbk','ignore').splitlines():
                fields = line.split('~')
                if len(fields)<3:
                    continue
                counter = fields[2]
                base,_,venue = counter.rpartition('.')
                if base in batch and venue in ('OQ','N','AM'):
                    counters[base]=counter
        except requests.RequestException:
            continue
    return counters


def _hkex_checkable(stamp,end):
    # A closing auction tick needs independent HKEX price *and* cash evidence.
    boundary=datetime.combine(end,datetime.min.time()).replace(hour=12 if end in HALF else 16)
    return (stamp==boundary-timedelta(seconds=1)
            or boundary+timedelta(minutes=8)<=stamp<boundary+timedelta(minutes=10))


def closed_quote(quote,market,end,*,confirmed_daily=False):
    """HK auction stamps can precede the end of the closing window by two minutes."""
    try:
        stamp=datetime.fromisoformat(quote.get('timestamp',''))
    except (ValueError,TypeError):
        return False
    if stamp.tzinfo:
        stamp=stamp.astimezone(ZoneInfo('America/New_York') if market=='US' else BJT)
    if stamp.date()!=end or not trading(market,end) or (quote.get('volume') or 0)<=0:
        return False
    if market=='US':
        return stamp.time()>=us_close_at(end).time()
    if market=='HK' and quote.get('hkex_close_verified'):
        if _hkex_checkable(stamp.replace(tzinfo=None),end):
            return True
    boundary=900 if market=='CN' else (12 if end in HALF else 16)*60+(8 if confirmed_daily else 10)
    return stamp.hour*60+stamp.minute>=boundary


def extend(old, quote, market, end):
    """Append only a completed session with continuity to the previous close."""
    if not closed_quote(quote,market,end):
        return None
    if not math.isclose(quote.get('prev_close') or 0,old['prices'][-1],rel_tol=.0001):
        return None
    return old['prices'][1:]+[quote['price']],old['volume'][1:]+[quote['volume']]


def normalize_history(root,data):
    """Re-read STAR bars on migration. Do not assume a uniform error in a rolling cache."""
    if data.get('volume_schema')=='shares-v2':
        return
    if data['market']=='CN':
        from modules.ingestion.session_amounts import lookup, same_close
        end=date.fromisoformat(data['session_date'])
        days=sessions('CN',end,60)
        star=[r for r in data['rows'] if volume_multiplier(quote_code(r['symbol'],'CN'),'CN')==1]
        quotes=lookup(root,'CN',days[-30:],{r['symbol'] for r in star})
        verified=[]
        for r in star:
            s=r['symbol']
            time.sleep(.5)
            raw=history('CN',s)
            shares=[]
            for day,price in zip(days,r['prices'],strict=True):
                close,volume=raw.get(day,(None,None))
                if not same_close(close,price) or not volume or volume<0:
                    raise ValueError(f'incomplete STAR migration: {s} {day}')
                q=quotes.get((s,str(day)))
                if q and same_close(q[0],price) and not .6<volume*price/q[1]<1.6:
                    raise ValueError(f'inconsistent STAR volume: {s} {day}')
                shares.append(volume)
            verified.append((r,shares))
        for row,volumes in verified:
            row['volume']=volumes
    data['volume_schema']='shares-v2'


def gather(root,m,end,previous=None):
    symbols, sectors = universe(root,m,end)
    pool = [s for s in symbols if equity(s,symbols[s],m)]
    quotes = fetch_quotes(pool,m)
    if m=='US':
        # Persist only already-received USD close observations. Delay in either
        # the Agent schedule or the historical service must not lose this day.
        from modules.ingestion.us_turnover import live_bars, save_bars
        observations=live_bars(end,quotes,datetime.now(BJT))
        quotes={row[1]:quotes[row[1]] for row in observations}
        try:
            save_bars(root,observations)
        except (OSError,sqlite3.Error,ValueError):
            import logging
            logging.getLogger(__name__).exception('US turnover cache write unavailable')
    if m=='HK':
        from modules.analysis.daily_peers import hkex_evidence
        candidates={}
        for s,q in quotes.items():
            if q.get('provider')!='Tencent' or not q.get('price'):
                continue
            try:
                stamp=datetime.fromisoformat(q['timestamp'])
            except (ValueError,KeyError,TypeError):
                continue
            if stamp.tzinfo:
                stamp=stamp.astimezone(BJT).replace(tzinfo=None)
            if _hkex_checkable(stamp,end):
                candidates[s]=q['price']
        confirmed=hkex_evidence(root,end,candidates,datetime.now(BJT)) if candidates else {}
        for s,(price,amount,source,checked) in confirmed.items():
            # The boundary volume is usable only with matching official turnover.
            if (quotes[s].get('amount') or 0)>0 and abs(quotes[s]['amount']-amount)<=1:
                quotes[s].update(amount=amount,hkex_close_verified=True,amount_source=source,
                                 hkex_checked_at=checked)
    same_day=sum((q.get('timestamp') or '')[:10]==str(end) and (q.get('price') or 0)>0 for q in quotes.values())
    if same_day<max(30,len(pool)*.65):
        raise ValueError('too few same-session quotes')
    try:
        from modules.monitor.close_caps import save
        save(root,m,end,quotes)
    except (OSError, TypeError, ValueError):
        logging.getLogger(__name__).warning('Supplemental close caps unavailable %s',m)
    eligible = []
    for s,q in quotes.items():
        if ((q.get('timestamp') or '')[:10] == str(end) and (q.get('market_cap') or 0) >= TIERS[m][-1]*1e8
                and (q.get('amount') or 0)>0 and (m!='HK' or q['price']>=5)
                and equity(s,q.get('name') or '',m)):
            eligible.append(s)
    # The historical liquidity core leaves space for today's busiest newcomers.
    liquid = sorted(eligible,key=lambda s:(-quotes[s]['amount'],s))
    from modules.monitor.trend_follow import stable_sample
    selected = stable_sample(liquid,previous,m,end,root)
    counts = Counter(pool=len(pool),session_quotes=same_day,quotes=len(quotes),qualified=len(eligible),sampled=len(selected))
    if previous and len(selected)<.65*previous['counts']['sampled']:
        raise ValueError('qualified sample collapsed')
    counters = us_counters(selected) if m=="US" else {}
    days = sessions(m,end,60)
    prior={}
    if previous and previous['market']==m and previous['session_date']==str(days[-2]):
        prior={r['symbol']:r for r in previous['rows']
               if m!='CN' or previous.get('volume_schema')=='shares-v2'
               or volume_multiplier(quote_code(r['symbol'],m),m)!=1}
    unavailable=threading.Event()
    def get(s):
        try:
            q=quotes[s]
            if not closed_quote(q,m,end,confirmed_daily=True):
                return 'not_closed',None
            cached=extend(prior[s],q,m,end) if s in prior else None
            if cached:
                prices,volume=cached
            else:
                if unavailable.is_set():
                    return 'source_error',None
                time.sleep(.35)
                points=history(m,counters[s] if m=='US' else s)
                if end not in points or not math.isclose(points[end][0],q['price'],rel_tol=.0001):
                    return 'close_mismatch',None
                if any(d not in points for d in days):
                    return 'incomplete',None
                prices,volume=[points[d][0] for d in days],[points[d][1] for d in days]
            if m in ('CN','HK') and not math.isclose(prices[-1],q['price'],rel_tol=1e-6,abs_tol=.00001):
                return 'amount_close_mismatch',None
            return 'valid',dict(symbol=s,name=q.get('name') or symbols[s],sector=sectors.get(s),
                                amount_timestamp=q['timestamp'],hkex_checked_at=q.get('hkex_checked_at'),
                                cap=q['market_cap']/1e8,amount=q['amount'],
                                prices=prices,volume=volume)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code in (403,429,501):
                unavailable.set()
            return 'source_error',None
        except (requests.RequestException,KeyError,ValueError,TypeError,IndexError):
            return 'source_error',None
    data=[]
    with ThreadPoolExecutor(max_workers=3) as ex:
        for reason,row in ex.map(get,selected):
            counts[reason]+=1
            if row:
                data.append(row)
    # If the history vendor fails, retain only incumbents with a verified new
    # close. Never replace a stock after a performance or eligibility test.
    if counts['source_error'] and prior:
        chosen=set(selected)
        reserve=[s for s in liquid if s in prior and s not in chosen]
        for s in reserve:
            if counts['cached_reserve']>=counts['source_error']:
                break
            if not extend(prior[s],quotes[s],m,end):
                continue
            reason,row=get(s)
            if row is not None:
                counts['cached_reserve']+=1
                counts['valid']+=1
                data.append(row)
    return dict(market=m,session_date=str(end),counts=dict(counts),rows=data,volume_schema='shares-v2')


def percentile(values, x):
    return (sum(v<x for v in values) + .5*values.count(x))/len(values)


def attach_turnover(root,data,end):
    """Freeze same-close monetary values, never volume times price, for the last 40 sessions."""
    from modules.ingestion.session_amounts import lookup, same_close, valid
    m=data['market']
    if m=='US':
        from modules.ingestion.us_turnover import attach
        attach(root,data,end)
        return
    if m not in ('CN','HK'):
        return
    days=sessions(m,end,40)
    cash=lookup(root,m,days,{r['symbol'] for r in data['rows']})
    for r in data['rows']:
        observed,source,stamps=[],[],[]
        for day,p in zip(days,r['prices'][-40:],strict=True):
            q=cash.get((r['symbol'],str(day)))
            if q and same_close(p,q[0]):
                observed.append(q[1]);source.append(q[2]);stamps.append(q[3])
            elif day==end and m=='HK' and r.get('hkex_checked_at') and valid(r.get('amount')):
                from modules.ingestion.hk_turnover import SOURCE
                observed.append(r['amount']);source.append(SOURCE);stamps.append(r['hkex_checked_at'])
            elif day==end and valid(r.get('amount')) and closed_quote(
                    {'volume':r['volume'][-1],'timestamp':r.get('amount_timestamp')},m,end,confirmed_daily=True):
                # Today's amount was collected on the same Tencent close as the price.
                observed.append(r['amount']);source.append('Tencent EOD')
            else:
                observed.append(None);source.append(None)
        r.update(cash_observed=observed,cash_provider=source,cash_checked_at=max(stamps,default=None))


def trading_value(row):
    """Require complete windows. Never compare an observed window to a proxy."""
    actual=row.get('cash_observed') or []
    fallback=[x*y for x,y in zip(row['prices'][-40:],row['volume'][-40:])]
    def complete(n):
        return len(actual)>=n and all(isinstance(v,(int,float)) and not isinstance(v,bool)
                    and math.isfinite(v) and v>0 for v in actual[-n:])
    direct=complete(20)
    both=direct and complete(40)
    cash=actual if both else fallback
    latest=median((actual if direct else fallback)[-20:])
    previous=median(cash[-40:-20])
    return latest,median(cash[-20:])/previous if previous>0 else 0, direct, both


def features(data):
    m,end = data['market'],date.fromisoformat(data['session_date'])
    days = sessions(m,end,60)
    indices = [max(i for i,d in enumerate(days) if d <= end-timedelta(days=n)) for n in (20,60)]
    result=[]
    for a in data['rows']:
        p,v=chart(a),a['volume']
        if (not equity(a['symbol'],a['name'],m) or a['cap'] < TIERS[m][-1] or len(p)!=60 or len(v)!=60 or v[-1]<=0 or not all(math.isfinite(x) and x>0 for x in p)
                or not all(math.isfinite(x) and x>=0 for x in v)
                or any(not .55 < y/x < 1.8 for x,y in zip(p,p[1:]))):
            continue
        r20,r60=[100*(p[-1]/p[i]-1) for i in indices]
        liquidity,ratio,direct,both=trading_value(a)
        if liquidity<=0 or ratio<=0:
            continue
        ma20=sum(p[-20:])/20
        ma60=sum(p)/60
        above=sum(p[i]>=sum(p[i-19:i+1])/20 for i in range(40,60))/20
        steady=sum(p[i]>p[i-5] for i in range(24,60,5))/8
        dd=max(1-p[i]/max(p[20:i+1]) for i in range(20,60))
        risk=math.sqrt(sum(math.log(y/x)**2 for x,y in zip(p[-21:],p[-20:]))/20)
        gains=[y/x-1 for x,y in zip(p[-21:],p[-20:])]
        jumps=sum(g>=.08 for g in gains)
        i=next(i for i,floor in enumerate(TIERS[m]) if a['cap']>=floor)
        result.append(dict(price_basis=data.get('price_basis'),symbol=a['symbol'],raw_symbol=a['symbol'],name=a['name'],sector=a['sector'],
            sector_source=a.get('sector_source'),sector_asof=a.get('sector_asof'),
            price=p[-1],price_date=str(end),market_cap=round(a['cap'],2),amount=a['amount'],
            tier=i,return_20d=r20,return_60d=r60,return_pct=r60,baseline_dates=[str(days[j]) for j in indices],
            liquidity=liquidity,volume_ratio=ratio,
            liquidity_basis='reported_20' if direct else 'price_volume_proxy',
            turnover_ratio_basis='reported_40' if both else 'price_volume_proxy',
            ma_gap_pct=100*(ma20/ma60-1),
            high_gap_pct=100*(p[-1]/max(p)-1),above=p[-1]>=ma20,
            persistence=.6*above+.4*steady,drawdown=dd,risk=risk,
            jump_days=jumps,**robust_path(p,indices[0]),above_days=round(above*20),spark=p[-20:]))
    return result


def shortlist(data, rows=None, *, legacy=False, v6=False):
    if rows is None:
        rows=features(data)
    if len(rows)<30 or len(rows)<.65*data['counts']['sampled'] or data['counts']['quotes']<.7*data['counts']['pool']:
        raise ValueError('insufficient validated market coverage')
    if not legacy and not v6:
        from modules.monitor import trend_stages
        data['themes']=trend_stages.paths(data,rows)
        return trend_stages.select(rows)
    keys=('return_20d','return_60d','liquidity','volume_ratio','drawdown','risk')
    values={k:[r[k] for r in rows] for k in keys}
    passed=[]
    for source in rows:
        r=dict(source)
        ps={k:percentile(values[k],r[k]) for k in keys}
        a,b=FLOORS[r['tier']]
        strength=.45*ps['return_20d']+.55*ps['return_60d']
        floors=(r['return_20d']<a or r['return_60d']<b) if legacy else min(r['return_20d'],r['return_60d'])<=0
        if (floors or strength<.60 or ps['liquidity']<.20
                or not r['above'] or r['ma_gap_pct']<1 or r['high_gap_pct'] < -15 or r['persistence']<.5):
            continue
        peers=[p for p in rows if r['sector'] and r['sector']==p['sector']]
        r['market_percentile']=round(strength*100,1)
        r['peer_count']=len(peers)
        if len(peers)>=5:
            sector=sum(percentile([p[k] for p in peers],r[k]) for k in keys[:2])/2
            strength=.75*strength+.25*sector
            r['industry_percentile']=round(sector*100,1)
        if not legacy:
            # Former size thresholds are smooth score anchors. Only positive paths qualify.
            absolute=.45*min(1,r['return_20d']/a)+.55*min(1,r['return_60d']/b)
            strength=.8*strength+.2*absolute
            retained=min(1,max(0,r['ex_best_pct']/r['return_20d']))
            r['persistence']=.6*r['persistence']+.2*retained+.2*r['positive_weeks']/4
        liquid=.75*ps['liquidity']+.25*ps['volume_ratio']
        stability=1-.6*ps['drawdown']-.4*ps['risk']
        r['liquidity_percentile']=round(100*ps['liquidity'],1)
        r['base_score']=30*strength+25*r['persistence']+20*liquid+15*stability
        # Sort the same eligible universe by risk profile first. Preserve the
        # previous normalized score as an auditable tie-break within each band.
        flags=[]
        if r['drawdown'] >= .25:
            flags.append('深回撤')
        if ps['risk']>=.90 and r['risk']>=.04:
            flags.append('高波动')
        if r['jump_days']>=3:
            flags.append('集中急涨')
        profile='swing' if flags else 'steady'
        if not legacy and not flags and r['ex_best_pct'] < .5*r['return_20d']:
            profile='jump'
            flags.append('单日主导')
        r.update(flags=flags, risk_percentile=round(100*ps['risk'],1),
                 profile=profile,
                 components=dict(strength=round(30*strength,2), persistence=round(25*r['persistence'],2),
                                 liquidity=round(20*liquid,2), stability=round(15*stability,2)))
        passed.append(r)
    return sorted(passed,key=lambda r:(-r['base_score'],r['symbol']))


def evidence(items,end):
    # Ownership changes only. Insider sales, custody and changes in position
    # value alone are not proof that institutions bought or sold shares.
    for key in ('institution_holding','fund_holding','alpha_institutional'):
        for item in items:
            if item.get('key')!=key or not item.get('source'):
                continue
            try:
                raw=str(item['asof'])
                if re.fullmatch(r'20[0-9]{2}[1-4]',raw):
                    quarter=int(raw[-1])
                    stamp=date(int(raw[:4]),quarter*3,[31,30,30,31][quarter-1])
                else:
                    stamp=date.fromisoformat(raw[:10])
                if key!='alpha_institutional' and not (item['start_value']>0 and item['end_value']>=0):
                    continue
                delta=float(item['delta_pct' if key=='alpha_institutional' else 'delta_abs'])
                if 0<=(end-stamp).days<=130 and math.isfinite(delta):
                    return dict(asof=str(stamp),key=key,delta=delta,source=item['source'])
            except (ValueError,KeyError,TypeError):
                continue
    return None


def rank(data, lookup, capture=None, *, frozen_proofs=None):
    rows=features(data)
    data['control_universe']=[r['symbol'] for r in rows]
    signals=scan(data,rows)
    candidates=shortlist(data,rows)
    from modules.monitor import trend_stages
    baseline=shortlist(data,rows,legacy=True)
    shadow=shortlist(data,rows,v6=True)
    tracks=data.get('tracking',{})
    signals=trend_stages.annotate(data,rows,candidates,signals,tracks)
    data['simple_20s']=[r['symbol'] for r in sorted(rows,key=lambda r:(-r['return_20s_pct'],r['symbol']))[:10]]
    data['observed']=[r['symbol'] for r in rows]
    data['states']={r['symbol']:{k:r[k] for k in trend_stages.STAGE_FIELDS+('tags',) if k in r}
                    for r in rows if r['symbol'] in data.get('follow',())}
    m=data['market']
    info={}
    # Size each enrichment request within the existing US provider limit.
    symbols=list(dict.fromkeys(r['symbol'] for r in candidates+baseline+shadow))
    for start in range(0,len(symbols) if frozen_proofs is None else 0,8):
        batch=symbols[start:start+8]
        try:
            info.update(lookup(m,batch))
        except Exception:
            continue
    end=date.fromisoformat(data['session_date'])
    for r in candidates+baseline+shadow:
        payload=info.get(r['symbol']) or {}
        for k,v in payload.items():
            if k.startswith('inst_') or k in ('capital_signal','capital_signal_coverage'):
                r[k]=v
        signal=payload.get('capital_signal') or {}
        r['capital_signal_items']=signal.get('items') or []
        r['capital_signal_score']=signal.get('score') or 0
        proof=(evidence(r['capital_signal_items'],end) if frozen_proofs is None
               else frozen_proofs.get(r['symbol']))
        r['inst_used']=bool(proof)
        r['institution_evidence']=proof
        bonus=5
        if proof:
            bonus=10 if proof['delta']>0 else 0 if proof['delta']<0 else 5
        r['trend_score']=round(r['base_score']+bonus if proof else r['base_score']/0.9,2)
        r['catalyst_tags']='同池强度 P%.0f · 流动性 P%.0f · 高点回撤 %.1f%%' % (
            r['market_percentile'],r['liquidity_percentile'],-r['high_gap_pct'])
        if proof:
            r['catalyst_tags']+=' · 持仓数据 '+proof['asof']
        for k in ('return_20d','return_60d','return_pct','ma_gap_pct','high_gap_pct'):
            r[k]=round(r[k],2)
    for r in candidates:
        r['inst_used']=False
        r['trend_score']=round(r['base_score'],2)
        if r.get('institution_evidence'):
            r['catalyst_tags']+='（仅供参考）'
    shadow.sort(key=lambda r:(-r['trend_score'],r['symbol']))
    data['v6_groups']={g:[r['symbol'] for r in shadow if r['profile']==g] for g in ('steady','jump','swing')}
    baseline.sort(key=lambda r:(-r['trend_score'],r['symbol']))
    data['legacy']=[r['symbol'] for r in baseline]
    data['legacy_groups']={g:[r['symbol'] for r in baseline if r['profile']==g] for g in ('steady','swing')}
    old_rank={s:n for n,s in enumerate(data['legacy'],1)}
    data['signals']=signals
    previous=sorted(candidates,key=lambda r:(-r['trend_score'],r['symbol']))
    for n,row in enumerate(previous,1):
        row['score_rank']=n
        row['legacy_rank']=old_rank.get(row['symbol'])
    # The swing subset remains available as a separate view, never fills a steady quota.
    steady,jump,swing=([r for r in previous if r['profile']==g] for g in ('steady','jump','swing'))
    if capture is not None:
        capture.extend(previous)
    return dict(price_basis=data.get('price_basis'),adjustment_source=data.get('adjustment_source'),themes=data['themes'],version=VERSION,session_date=str(end),market=m,generated_at=datetime.now(BJT).isoformat(),
                counts=dict(data['counts'],ranking_pool=len(rows),
                            cash20=sum(r['liquidity_basis']=='reported_20' for r in rows),
                            cash40=sum(r['turnover_ratio_basis']=='reported_40' for r in rows),sector_coverage=sum(bool(r['sector']) for r in rows),
                            sector_scored=sum('industry_percentile' in r for r in candidates),eligible=len(candidates),steady=len(steady),jump=len(jump),swing=len(swing),signals=len(signals)),
                items=steady[:10],jump=jump[:10],swing=swing[:10],signals=signals)


def read_board(root, market, now):
    markets,meta,swing,jump,signals={},{},{},{},{}
    for m in ([market] if market else TIERS):
        end=str(endpoint(m,now))
        try:
            board=json.loads((root/'data/slow_trend'/f'{m}.json').read_text())
            if board.get('version')!=VERSION or board['market']!=m or board['session_date']!=end:
                raise ValueError('session mismatch')
            markets[m]=board['items']
            signals[m]=board.get('signals',[])
            from modules.monitor.risk_details import apply
            apply(root,m,end,board.get('generated_at'),signals[m],now)
            jump[m]=board.get('jump',[])
            swing[m]=board.get('swing',[])
            from modules.ingestion.sector_overlay import read, add_labels
            labels=read(root,m,date.fromisoformat(end),now)
            for group in (markets[m],signals[m],jump[m],swing[m]):
                add_labels(group,labels)
            meta[m]={k:board[k] for k in ('session_date','generated_at','counts')}
            meta[m]['themes']=board.get('themes',[])
            meta[m]['price_basis']=board.get('price_basis')
            meta[m]['adjustment_source']=board.get('adjustment_source')
            for k in ('tracked_count','tracked_missing'):
                meta[m][k]=board['counts'].get(k)
            counts=meta[m]['counts']
            if 'ranking_pool' not in counts or (labels and counts.get('sector_coverage',0)<counts['ranking_pool']):
                try:
                    hist=json.loads((root/'data/slow_trend'/f'{m}.history.json').read_text())
                    if hist.get('session_date')==end and hist.get('market')==m:
                        cohort=features(hist)
                        counts['ranking_pool']=len(cohort)
                        counts['sector_coverage']=sum(bool(r.get('sector')) or r['symbol'] in labels for r in cohort)
                except (OSError,ValueError,KeyError,TypeError):
                    pass
            try:
                evaluation=json.loads((root/'data/slow_trend'/f'{m}.evaluation.json').read_text())
                if evaluation.get('session_date')==end and evaluation.get('version')==VERSION:
                    meta[m]['evaluation']=evaluation['results']
            except (OSError,ValueError,KeyError,AttributeError):
                pass
        except (OSError, ValueError, KeyError):
            markets[m]=[]
            meta[m]=dict(session_date=end,pending=True)
    return dict(mode='slow',days=60,limit=10,market=market,markets=markets,meta=meta,
                stale=any(v.get('pending') for v in meta.values()),version=VERSION,swing=swing,jump=jump,signals=signals)
