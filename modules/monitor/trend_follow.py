"""Keep public ranks independent of private follow-up. Never store account attributes."""
from collections import defaultdict
from datetime import date,timedelta,datetime
from statistics import median
import json
import math
import time
import logging
import sqlite3

from modules.monitor.adjusted_ranking import prices as chart, vector, discontinuity
from modules.monitor.trend_stages import phase, stamp, ORDER, LONG_FIELDS

LOG=logging.getLogger(__name__)


def stable_sample(liquid,previous,m,end,root):
    """Select a stable, liquid core plus a same-day discovery sleeve."""
    from modules.monitor.slow_trend import sessions, trading_value
    from modules.ingestion import session_amounts,us_turnover
    days=sessions(m,end,21)[:-1]
    if len(liquid)<=360:
        return liquid
    cash=(us_turnover.lookup(root,days,liquid) if m=='US' else session_amounts.lookup(root,m,days,liquid))
    levels=defaultdict(list)
    for (s,d),row in cash.items():
        levels[s].append(row[1])
    values={s:median(v) for s,v in levels.items() if len(v)==20}
    if previous and previous.get('market')==m and previous.get('session_date')==str(days[-1]):
        allowed=set(liquid)
        for r in previous.get('rows',[]):
            if r['symbol'] in allowed and r['symbol'] not in values and len(r.get('volume',[]))==60:
                values[r['symbol']]=trading_value(r)[0]
    core=sorted(values,key=lambda s:(-values[s],s))[:260]
    return list(dict.fromkeys(core+liquid))[:360]


def targets(root,m,end,tracking):
    from modules.monitor.slow_trend import BJT,canonical,sessions
    from scripts.agent_research_focus import build_focus
    public=dict(tracking.get('shown',{}))
    for day in sessions(m,end,21)[:-1]:
        key=day+timedelta(days=int(m=='US'))
        path=root/'data/tg_daily_boards'/f'{m}_{key}.json'
        if not path.exists():
            continue
        try:
            doc=json.loads(path.read_text())
            if doc.get('market')!=m or doc.get('date')!=str(key):
                continue
            for r in doc['items']:
                s=canonical(r['symbol'],m)
                public[s]=max(public.get(s,''),str(day))
        except (ValueError,TypeError,OSError,KeyError):
            LOG.warning('Invalid dated board %s %s',m,key)
    from modules.listed_instruments import resolve
    public={s:stamp for s,stamp in public.items() if not resolve(m,s,'')}
    focus=[]
    try:
        doc=build_focus(root,datetime.now(BJT)) or {}
        focus=sorted({canonical(r['symbol'],m) for r in doc.get('items',[]) if r['market']==m})
    except Exception as exc:
        LOG.warning('Research list unavailable: %s',type(exc).__name__)
    return focus,sorted(public,key=lambda s:(public[s],s),reverse=True)


def archived_paths(root,m,end,missing):
    """Use independently dated close/cash history for price-only surveillance."""
    from modules.monitor.slow_trend import sessions
    from modules.ingestion import session_amounts,us_turnover
    days=sessions(m,end,25)
    out={}
    if not missing:
        return out
    cash=(us_turnover.lookup(root,days,missing) if m=='US' else session_amounts.lookup(root,m,days,missing))
    for s in missing:
        window=[cash.get((s,str(d))) for d in days]
        if not all(window):
            continue
        prices=[bar[0] for bar in window]
        if all(math.isfinite(x) and x>0 for x in prices) and all(.55<b/a<1.8 for a,b in zip(prices,prices[1:])):
            out[s]=dict(symbol=s,name=s,prices=prices,volume=None,coverage='price_only',
                        source=sorted(set(bar[2] for bar in window)))
    return out


def off_board(data,end,missing,*,limit=24,budget=20):
    """Only cold paths that cannot be reconstructed locally require requests."""
    from modules.monitor.slow_trend import sessions,history,us_counters,equity,fetch_quotes,closed_quote
    m=data['market']
    days=sessions(m,end,60)
    out={}
    began=time.monotonic()
    syms=[s for s in missing if equity(s,'',m)][:limit]
    if not syms:
        return {}
    quotes=fetch_quotes(syms,m,timeout=6)
    counters=us_counters(syms) if m=='US' else {}
    for s in syms:
        if time.monotonic()-began>budget:
            break
        q=quotes.get(s,{})
        if not closed_quote(q,m,confirmed_daily=True,end=end) or not equity(s,q.get('name') or '',m):
            continue
        try:
            time.sleep(.35)
            bars=history(m,counters[s] if m=='US' else s)
            p,v=zip(*(bars[d] for d in days))
            if not math.isclose(p[-1],q['price'],rel_tol=.0001) or v[-1]<=0 or any(
                    not .55<y/x<1.8 for x,y in zip(p,p[1:])):
                continue
            out[s]=dict(symbol=s,name=q.get('name') or s,prices=p,volume=v)
        except Exception as e:
            if getattr(getattr(e,'response',None),'status_code',0) in (401,403,429,501):
                break
    return out


def attach(root,data,end,board,*,online=False):
    """Only the shared public book enters general signal lists. Focus stays in its opted-in export."""
    from modules.monitor.slow_trend import BJT
    tracking=data.get('tracking',{})
    focus,public=targets(root,data['market'],end,tracking)
    names=list(dict.fromkeys(focus+public))
    # Only bars that passed the feature screen may supply the full strategy state.
    syms=set(data['observed'])
    rows={r['symbol']:r for r in data['rows']}
    from modules.monitor.slow_trend import sessions
    from modules.monitor import adjustment_sources as factors,follow_sources
    from modules.listed_instruments import resolve
    m=data['market']
    verified=data.get('price_basis')=='qfq'
    records=factors.load(root,m,end) if verified else {}
    missing=[s for s in names if s not in syms and not resolve(m,s,'')]
    failures={s:'non_equity' for s in names if resolve(m,s,'')}
    extra=archived_paths(root,data['market'],end,missing)
    if missing and verified:
        try:
            extra.update(follow_sources.paths(root,m,end,missing,online=online))
        except (OSError,ValueError,KeyError,TimeoutError,sqlite3.Error) as e:
            LOG.warning('Supplemental price and volume unavailable %s',type(e).__name__)
    if online:
        try:
            extra.update(off_board(data,end,[s for s in missing if s not in extra]))
        except Exception as e:
            LOG.warning('Independent risk coverage incomplete %s',type(e).__name__)
    alerts={s:r for s,r in data.get('states',{}).items() if s in names}
    for s in list(alerts):
        # Prior daily leaders and enabled focus symbols deserve a structural
        # check even when the entire peer group fell together.
        bar=rows[s]
        changes=phase(chart(bar),None if bar.get('volume_break') else bar['volume'],True)
        record=alerts[s]
        if '趋势破坏' in changes and '趋势破坏' not in record['risk_flags']:
            record['risk_flags']=['趋势破坏']+record['risk_flags']
            record['reasons']=[changes['趋势破坏']]+record['reasons']
            record.update(stage='趋势破坏',change='unknown',tags=['趋势破坏']+record['tags'],new_tags=[])
    for s in names:
        if s in alerts:
            continue
        if s in failures:
            continue
        r=extra.get(s) or rows.get(s)
        if not r:
            continue
        raw=r['prices']
        if not 25<=len(raw)<=60 or any(not x>0 or not math.isfinite(x) for x in raw):
            failures[s]='incomplete_verified_prices'
            continue
        p=vector(records.get(s),sessions(m,end,len(raw)),raw) if verified else raw
        if not p:
            failures[s]='adjustment_missing'
            continue
        if not r.get('raw_jump_confirmed') and any(not .55<y/x<1.8 for x,y in zip(p,p[1:])):
            failures[s]='unverified_jump'
            continue
        v=r.get('volume')
        if (not v or len(v)!=len(p) or any(not x or x<=0 or not math.isfinite(x) for x in v)
                or discontinuity(raw,p)):
            v=None
        reasons=phase(p,v,True)
        tags=[tag for tag in ORDER if tag in reasons]
        alerts[s]=dict(**stamp(tags,[],False),tags=tags,reasons=[reasons[t] for t in tags],
                       coverage='price_volume_only' if v else 'price_only',source=r.get('source'),
                       return_5s=round(100*(p[-1]/p[-6]-1),2))
    data['public_follow']={s:alerts[s]['risk_flags'] for s in public if s in alerts}
    board['counts'].update(tracked_count=len(public),tracked_missing=sum(s not in alerts for s in public))
    for key,coverage in [('tracked_full','full'),('tracked_volume','price_volume_only'),('tracked_price_only','price_only')]:
        board['counts'][key]=sum(s in alerts and alerts[s].get('coverage','full')==coverage for s in public)
    data['follow_results']={s:dict(alerts[s],coverage=alerts[s].get('coverage','full'))
                            if s in alerts else dict(coverage='missing',missing_reason=failures.get(s,'no_complete_verified_path'))
                            for s in names}
    # Reattach price-only alerts for public alumni. Membership in a private
    # list can neither make a ticker public nor change its public risk tag.
    previous=tracking.get('previous',{})
    current={r['symbol']:r for r in board['signals']}
    for s in public:
        state=alerts.get(s)
        if not state:
            continue
        if not state['risk_flags']:
            continue
        bar=extra.get(s) or rows[s]
        hit=current.get(s)
        if not hit:
            p=chart(bar) if s in syms else bar['prices']
            hit=dict(symbol=s,name=bar['name'][:64],price=p[-1],sector=bar.get('sector'),
                     return_5s=state.get('return_5s',round(100*(p[-1]/p[-6]-1),2)),coverage=state.get('coverage','full'))
            board['signals'].append(hit)
        if hit.get('tags')!=state['tags']:
            was=tracking.get('prior_risks',{})
            comparable=previous if s in syms else was
            hit.update(tags=state['tags'],reasons=state['reasons'],
                       **stamp(state['tags'],comparable.get(s,[]),s in comparable))
    board['signals'].sort(key=lambda r:(not bool(r['new_tags']),ORDER.index(r['stage']),
                                       -abs(r.get('residual_z') or 0),-abs(r['return_5s']),r['symbol']))
    board['counts']['signals']=len(board['signals'])
    data.pop('states',None)
    groups=[board[k] for k in ('items','jump','swing','signals')]
    joined=[r for g in groups for r in g]
    try:
        from modules.monitor import long_context
        if online:
            featured=board['items']+[r for r in board['signals'] if r['new_tags']][:6]
            requested=[s for s in focus if s in syms]+[r['symbol'] for r in featured+joined]
            long_context.refresh(root,data,end,list(dict.fromkeys(requested)),limit=64,budget=55)
            from modules.monitor import long_supplement
            try:
                long_supplement.refresh(root,data,end,requested,limit=4,budget=20)
            except Exception as exc:
                LOG.warning('Long-window fallback unavailable %s',type(exc).__name__)
        background=long_context.context(root,data,end)
        for s in focus:
            if s in data['follow_results'] and s in background and s in syms:
                data['follow_results'][s]['long_context']={k:background[s][k] for k in LONG_FIELDS if k in background[s]}
        for r in joined:
            info=background.get(r['symbol'],{})
            if info and info.get('session_date')==str(end):
                r['long_context']={k:info[k] for k in LONG_FIELDS if k in info}
    except Exception as e:
        LOG.warning('Adjusted context unavailable %s',type(e).__name__)
    board['generated_at']=datetime.now(BJT).isoformat()
