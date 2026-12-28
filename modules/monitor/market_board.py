"""Read-only, exchange-close Market Trend. Only explicit intraday refresh reads network quotes."""
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta
import json
import math
from pathlib import Path
import sqlite3
from statistics import median
from threading import Lock
from time import monotonic

from modules.market_sessions import archive_trading_day
from modules.monitor.equity_signals import leave_out
from modules.monitor.adjusted_ranking import panel_view,prices as chart
from modules.monitor.slow_trend import VERSION, BJT, canonical, endpoint, equity, features, sessions, trading

ROOT = Path(__file__).resolve().parents[2]
WINDOWS = (3, 7, 14, 30, 60, 90, 180)
VENUES = ('CN','HK','US')
PRIORITY = {'agent_us_verified_close': 5, 'heatmap': 4, 'daily_hot': 3,
            'trend_pool_refresh_eod': 2, 'trend_pool_history_backfill': 1}
CACHE = {}
LOCKS = {m: Lock() for m in VENUES}


def read_file(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


def period_base(market, end, days):
    base = end - timedelta(days=days)
    while not trading(market,base):
        base -= timedelta(days=1)
    return base


def daily_sessions(root, m, month, now):
    """Use trading dates in UI; retain fixed original storage key for every TG list."""
    first = date.fromisoformat(month + '-01')
    after = (first.replace(day=28)+timedelta(days=4)).replace(day=1)
    last = endpoint(m, now)
    paths = (root/'data/tg_daily_boards').glob(m+'_*.json')
    days = {}
    for p in paths:
        try:
            day = date.fromisoformat(p.stem.split('_')[1])
            session = archive_trading_day(m, day)
        except (ValueError, IndexError):
            continue
        if session and session <= last:
            days[str(session)]=str(day)
    offset = timedelta(days=int(m=='US'))
    with closing(sqlite3.connect(f"file:{root}/data/ledger.db?mode=ro",uri=True)) as db:
        for (raw,) in db.execute("""SELECT DISTINCT date FROM trenddailybar WHERE
                market=? AND source='heatmap' AND date>=? AND date<?""",
                (m,str(first+offset),str(after+offset))):
            try:
                day = archive_trading_day(m,date.fromisoformat(raw))
            except (TypeError, ValueError):
                continue
            if day and day<=last:
                days.setdefault(str(day),raw)
    visible = {k:days[k] for k in sorted(days) if k.startswith(month)}
    return dict(month=month,market=m,days=list(visible),archive_dates=visible,
                latest=max(days,default=None),expected=str(last))


def valid_row(r):
    return (isinstance(r,dict) and isinstance(r.get('prices'),list) and len(r['prices'])==60
            and all(isinstance(p,(float,int)) and math.isfinite(p) and p>0 for p in r['prices']))


def pulse(root, m, now):
    expected = endpoint(m,now)
    data = read_file(root/'data/slow_trend'/f'{m}.history.json')
    out = dict(market=m,session_date=str(expected),pending=True)
    if data.get('session_date') != str(expected) or data.get('market') != m:
        return out
    try:
        eligible = {r['symbol'] for r in features(data)}
    except (TypeError,KeyError,ValueError,IndexError,StopIteration):
        return out
    closes = [chart(r) for r in data.get('rows',[]) if valid_row(r) and r['symbol'] in eligible]
    if not closes:
        return out
    moves = [100*(p[-1]/p[-2]-1) for p in closes]
    above = sum(p[-1] > sum(p[-20:])/20 for p in closes)
    return dict(out,pending=False,count=len(closes),up=sum(x>0 for x in moves),
                down=sum(x<0 for x in moves),median=round(median(moves),2),
                above_ma20_pct=round(100*above/len(closes),1))


def pct(sorted_values,x):
    return 50*(bisect_left(sorted_values,x)+bisect_right(sorted_values,x))/len(sorted_values)


def peer_stats(peers,ret):
    """Peers are sorted, including this row. Remove one observation even on a tie."""
    n=len(peers)-1
    if n<5:
        return None,None
    rank=50*(bisect_left(peers,ret)+bisect_right(peers,ret)-1)/n
    return leave_out(peers,ret),round(rank,1)


def clean_tags(text):
    return ' · '.join(x.strip() for x in (text or '').split('|')
                      if x.strip() not in ('','LLM不可用','搜索无结果','暂无新闻催化','unknown','Unknown'))[:160]


def load_panel(root,m,end,*,cutoff=None,frozen_history=None,use_us_window=True):
    """One bounded read of public market columns. Never substitute ingestion date for US close."""
    lo=period_base(m,end,180)
    earliest=min(lo,period_base(m,period_base(m,end,90),90))
    start,stop=str(earliest),str(end+timedelta(days=int(m=='US')))
    panel=defaultdict(dict)
    seed=defaultdict(set)
    tags={}
    names={}
    cap={}
    info={}
    quality=Counter()
    calendar={}
    def session(raw,history=False):
        if (raw,history) not in calendar:
            try:
                d=date.fromisoformat(raw)
                day=(d if trading(m,d) else None) if history else archive_trading_day(m,d)
            except (TypeError,ValueError):
                day=None
            calendar[raw,history]=day if day and earliest<=day<=end else None
        return calendar[raw,history]
    with closing(sqlite3.connect(f'file:{root}/data/ledger.db?mode=ro',uri=True,timeout=2)) as db:
        db.execute('BEGIN')
        # The Agent must never read a later backfill or a live replacement of a frozen panel.
        at=(cutoff.isoformat(),) if cutoff is not None else ()
        dated=' AND julianday(updated_at)<=julianday(?)' if at else ''
        seeded=' AND julianday(created_at)<=julianday(?)' if at else ''
        for raw,s,name,price,amt,src,tag in db.execute("""SELECT date,symbol,name,close,amount,source,catalyst_tags
                FROM trenddailybar WHERE date BETWEEN ? AND ? AND market=? AND close>0
                """+dated+" ORDER BY date,id",(start,stop,m,*at)):
            if src not in PRIORITY or not s or not isinstance(price,(float,int)) or not math.isfinite(price):
                continue
            day=session(raw,src=='trend_pool_history_backfill')
            if not day:
                quality['outside_session']+=1
                continue
            key=canonical(s,m)
            prior=panel[key].get(day)
            if prior:
                if not prior[0] or abs(prior[0]/price-1)>.005:
                    quality['conflicting_bars']+=1
                    if prior[2]==PRIORITY[src]:
                        panel[key][day]=(None,0,prior[2],src)
                        continue
                if prior[2] > PRIORITY[src]:
                    continue
            panel[key][day]=(price,amt if isinstance(amt,(int,float)) and amt>0 and math.isfinite(amt) else None,PRIORITY[src],src)
            if name:
                names[key]=name
            if tag and src=='heatmap':
                tags[key]=(day,clean_tags(tag))
        for raw,s in db.execute('SELECT date,symbol FROM trendseedpool WHERE market=? AND date BETWEEN ? AND ?'+seeded,(m,start,stop,*at)):
            day=session(raw)
            if day:
                seed[canonical(s,m)].add(day)
    slow=root/'data/slow_trend'
    hist=read_file(slow/f'{m}.history.json') if cutoff is None else (frozen_history or {})
    if hist.get('session_date')==str(end) and hist.get('market')==m:
        info.update(hist.get('sector_map',{}))
        dates=sessions(m,end,60)
        for row in hist.get('rows',[]):
            if not valid_row(row) or not row.get('symbol'):
                continue
            k=row['symbol']
            names[k]=row.get('name') or names.get(k,'')
            cap[k]=row.get('cap')
            if row.get('sector'):
                info[k]=(row['sector'],row.get('sector_source'),row.get('sector_asof'))
            for d,p in zip(dates,row['prices'],strict=True):
                amount=row.get('amount') if d==end else None
                prior_bar=panel[k].get(d)
                if d!=end and prior_bar and prior_bar[0] and math.isclose(p,prior_bar[0],rel_tol=.0001):
                    amount=prior_bar[1]
                panel[k][d]=(p,amount if isinstance(amount,(int,float)) and math.isfinite(amount) and amount>0 else None,6,'Tencent EOD')
    if m=='US' and use_us_window:
        from modules.ingestion.us_window import overlay
        overlay(root,panel,end,cutoff,quality)
    long=read_file(slow/f'{m}.long.json') if cutoff is None else {}
    if long.get('session_date')==str(end) and (m!='US' or use_us_window):
        for k,prices in long.get('rows',{}).items():
            if k not in panel or lo in panel[k] or not isinstance(prices,dict):
                continue
            # Old 180-day files cannot create a security, a session close, or
            # any 1..90 day baseline. Secondary quotes cannot validate each other.
            from modules.ingestion.us_window import agrees
            primary={d:v[0] for d,v in panel[k].items() if v[2]>0 and v[0]}
            overlaps=[d for d in primary if str(d) in prices]
            if (end not in primary or str(lo) not in prices or len(overlaps)<3
                    or (end-max(overlaps)).days>35
                    or any(not agrees(primary[d],prices[str(d)]) for d in overlaps)
                    or any(not agrees(v,v) for v in prices.values())):
                quality['secondary_mismatch']+=1
                continue
            boundary=period_base(m,end,90)
            for raw,value in prices.items():
                day=session(raw,True)
                if day and day<boundary:
                    panel[k].setdefault(day,(value,None,0,'Yahoo close'))
    board=read_file(slow/f'{m}.json') if cutoff is None else {}
    evidence={r['symbol']:r for r in board.get('items',[])+board.get('swing',[])+board.get('jump',[])
              if board.get('session_date')==str(end) and board.get('version')==VERSION}
    from modules.ingestion import sector_overlay, session_amounts
    for symbol,classification in sector_overlay.read(root,m,end,cutoff).items():
        info.setdefault(symbol,classification)
    if m=='US':
        from modules.ingestion import us_turnover
        dates={end} | {period_base(m,end,n) for n in (1,3,7,14,30)}
        us_turnover.overlay(root,panel,dates,cutoff,quality)
    elif m in session_amounts.UNIT:
        dates={end} | {period_base(m,end,n) for n in (1,3,7,14,30)}
        session_amounts.overlay(root,m,panel,dates,cutoff,quality)
    from modules.monitor.close_caps import overlay
    overlay(root,m,end,panel,cap,names,cutoff)
    return panel,seed,names,cap,info,tags,quality,evidence


def close_board(root,m,end,days,limit,inputs=None,*,capture=None):
    view=panel_view(root,m,end,inputs or load_panel(root,m,end))
    panel,seed,names,caps,sectors,tags,stats,evidence=view
    stats=stats.copy()
    base=period_base(m,end,days)
    rows=[]
    for sym,series in panel.items():
        name=names.get(sym,'')
        if not equity(sym,name,m):
            stats['non_equity']+=1
            continue
        if end not in series or not series[end][0]:
            stats['missing_end']+=1
            continue
        if base not in series or not series[base][0]:
            stats['missing_base']+=1
            continue
        last,amount,_,source=series[end][:4]
        provider_amount,checked=(series[end][4:6] if len(series[end])>=6 else (None,None))
        points=[series[d][0] for d in sorted(series) if base<=d<=end and series[d][0]]
        if any(not .52 < b/a < 1.9 for a,b in zip(points,points[1:])):
            stats['possible_corporate_action']+=1
            continue
        ret=100*(last/points[0]-1)
        # For a period with insufficient observations, do not infer a path.
        visits=sum(base < d <=end for d in seed[sym])
        tag=tags[sym][1] if sym in tags and base < tags[sym][0] <=end else ''
        label,provider,observed=sectors.get(sym,(None,None,None))
        rows.append(dict(symbol=sym,name=name,price=last,price_date=str(end),
            return_pct=round(ret,3),amount=amount,amount_source=provider_amount,
            amount_source_checked_at=checked,market_cap=caps.get(sym),sector=label,
            sector_source=provider,sector_asof=observed,
            days_on_list=visits,catalyst_tags=tag,
            source=source,base_source=series[base][3],baseline_date=str(base),
            observed_bars=len(points)))
    returns=sorted(r['return_pct'] for r in rows)
    amounts=sorted(r['amount'] for r in rows if r['amount'])
    med=median(returns) if rows else None
    groups=defaultdict(list)
    for row in rows:
        if row['sector']:
            groups[row['sector']].append(row['return_pct'])
    waves=[]
    for label,group in groups.items():
        group.sort()
        up=sum(ret>0 for ret in group)
        if len(group)>=5 and up>len(group)/2 and median(group)>max(0,med):
            waves.append(dict(name=label,up=up,count=len(group),median_pct=round(median(group),2)))
    waves.sort(key=lambda r:(-r['median_pct'],-r['count'],r['name']))
    if capture is not None:
        # The denominator includes flat and declining shares, before display limits.
        capture.update(rows=rows,groups=groups,waves=waves)
    winners=[]
    for r in rows:
        if r['return_pct']<=0:
            continue
        strength=pct(returns,r['return_pct'])
        liquidity=pct(amounts,r['amount']) if r['amount'] and len(amounts)>=10 else None
        # This is the unweighted return benchmark. Past appearances and size
        # cannot boost today's score through the shortlist itself.
        r.update(trend_score=round(strength,2),market_percentile=round(strength,1),
                 liquidity_percentile=round(liquidity,1) if liquidity is not None else None,
                 excess_pp=round(r['return_pct']-med,2))
        peers=groups.get(r['sector'],[])
        peer_med,_=peer_stats(peers,r['return_pct'])
        r.update(peer_count=len(peers)-1 if peers else None,
                 sector_excess_pp=round(r['return_pct']-peer_med,2) if peer_med is not None else None)
        winners.append(r)
    winners.sort(key=lambda r:(-r['trend_score'],-r['return_pct'],r['symbol']))
    pending=len(rows)<10
    selected=[] if pending else winners[:limit]
    for r in selected:
        e=evidence.get(r['symbol'],{})
        for key in ('capital_signal_items','capital_signal_coverage','capital_signal_score'):
            if key in e:
                r[key]=e[key]
    meta=dict(session_date=str(end),baseline_date=str(base),pending=pending,
              sector_leaders=[] if pending else waves[:3],sector_coverage=sum(map(len,groups.values())),
              median_pct=round(med,2) if med is not None else None,
              counts=dict(valid=len(rows),eligible=len(winners),amounts=len(amounts),**stats))
    meta.update(peer_includes_self=False,window='calendar_days',price_basis='price_only_unverified_adjustment',scope='trend_candidate_pool',currency={'CN':'CNY','US':'USD','HK':'HKD'}[m])
    if stats.get('qfq_required'):
        from modules.monitor.adjustment_sources import source_label
        meta.update(price_basis='qfq',adjustment_source=source_label(m))
        for r in selected:
            r['price_basis']='qfq'
    return dict(version='close-3' if stats.get('qfq_required') else 'close-2',market=m,days=days,limit=limit,markets={m:selected},
                meta={m:meta},stale=pending)


def cached_signals(m, boards):
    """One lookup per visible symbol. Never start remote enrichment on an HTTP request."""
    from modules.ingestion.institutional_factor import _capital_cache_key, _is_capital_fresh
    from core.cache import get_cache
    lookup={}
    for response in boards.values():
        for row in response['markets'][m]:
            key=row['symbol']
            if row.get('capital_signal_items'):
                continue
            if key not in lookup:
                item=get_cache(_capital_cache_key(m,key))
                lookup[key]=(item.get('capital_signal') or {}) if isinstance(item,dict) and _is_capital_fresh(item) else {}
            sig=lookup[key]
            if sig.get('items'):
                row['capital_signal_items']=sig['items']
                row['capital_signal_score']=sig.get('score')


def board(root,m,days,limit,now):
    end=endpoint(m,now)
    key=(root,m,end)
    with LOCKS[m]:
        current=monotonic()
        if key not in CACHE or current-CACHE[key][0]>=180:
            inputs=panel_view(root,m,end,load_panel(root,m,end))
            boards={n:close_board(root,m,end,n,200,inputs) for n in WINDOWS}
            from modules.monitor.sector_rotation import sector_rotation
            from modules.monitor.rotation_detail import detail_labels,member_names
            display=member_names(root,m,inputs[0],inputs[2])
            labels=detail_labels(root,m,end,inputs[4],inputs[0])
            for n in (3,7,14,30,60,90):
                rotation=sector_rotation(m,inputs[0],inputs[4],display,end,n,interactive=True)
                if labels:
                    rotation['detail']=sector_rotation(m,inputs[0],labels,display,end,n,interactive=True)
                boards[n]['meta'][m]['rotation']=rotation
            if root == ROOT:
                try:
                    cached_signals(m,boards)
                except (TypeError,ValueError,KeyError,AttributeError,OSError,sqlite3.Error):
                    import logging
                    logging.getLogger(__name__).warning('Ignoring invalid cached signal for %s',m)
            # Retain only the compact result, never the full price panel.
            for old in tuple(CACHE):
                if old[1]==m:
                    CACHE.pop(old,None)
            CACHE[key]=(current,boards)
        result=CACHE[key][1][days]
        return dict(result,limit=limit,markets={m:result['markets'][m][:limit]})

# Daily history and previous cash stay raw until the current session is known.
LIVE_CACHE = {}


def quote_board(root,m,days,limit,now):
    """Re-rank the whole comparable pool on one as-of, never rebase the old top N."""
    from modules.monitor.adjustment_sources import session_at, load
    from modules.market_sessions import NY
    from modules.ingestion.tencent_quote import fetch_quotes
    venue=NY if m=='US' else BJT
    local=now.astimezone(venue)
    session=session_at(m,now)
    completed=endpoint(m,now)
    if completed==session:
        return dict(board(root,m,days,limit,now),price_mode='last_close')
    if session<completed or local.date()!=session:
        raise ValueError('unverified live calendar')
    with LOCKS[m]:
        key=(root,m,session)
        stamp=monotonic()
        cached=LIVE_CACHE.get(key)
        if not cached or stamp-cached[0]>90:
            inputs=load_panel(root,m,completed)
            panel,seed,names,caps,sectors,tags,stats,evidence=inputs
            factors=load(root,m,session,cutoff=now)
            pool=[s for s in panel if completed in panel[s] and panel[s][completed][0]
                  and equity(s,names.get(s,'') or '',m)]
            targets=[s for s in pool if s in factors]
            ready=len(targets)>=max(10,.9*len(pool))
            quotes=fetch_quotes(sorted(targets),m,timeout=4) if ready else {}
            chosen={}
            for s,q in quotes.items():
                if s not in panel or q.get('session_scope')!='regular' or q.get('symbol')!=s:
                    continue
                try:
                    ts=datetime.fromisoformat(q['timestamp'])
                    ts=ts.astimezone(venue) if ts.tzinfo else ts.replace(tzinfo=venue)
                    if (ts.date()!=session or (ts.hour,ts.minute)<(9,30) or ts>local+timedelta(minutes=2)
                            or not q.get('price') or not math.isfinite(q['price']) or q['price']<=0
                            or not q.get('volume') or q['volume']<=0):
                        continue
                    if local-ts>timedelta(minutes=30):
                        # During a lunch recess allow the last morning observation.
                        if m=='US' or (local.hour,local.minute)>(13,15) or (ts.hour,ts.minute)<(
                                (11,25) if m=='CN' else (11,55)):
                            continue
                    series=dict(panel[s])
                    series[session]=(q['price'],q.get('amount'),7,'Tencent intraday')
                    chosen[s]=series
                except (KeyError,ValueError,TypeError):
                    continue
            stats=stats.copy()
            stats.update(live_pool=len(pool),live_factors=len(targets),live_quotes=len(chosen))
            # Suppress a partial batch when the factor job or the quote feed is late.
            if not ready or len(chosen)<.7*len(pool):
                chosen={}
            inputs=panel_view(root,m,session,(chosen,seed,names,caps,sectors,tags,stats,evidence),cutoff=now)
            boards={n:close_board(root,m,session,n,200,inputs) for n in WINDOWS}
            for old in tuple(LIVE_CACHE):
                if old[1]==m:
                    LIVE_CACHE.pop(old,None)
            LIVE_CACHE[key]=(stamp,boards)
        else:
            boards=cached[1]
        result=boards[days]
        return dict(result,limit=limit,markets={m:result['markets'][m][:limit]},price_mode='intraday')
