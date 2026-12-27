"""Keep quote, cash and volume evidence in original units. Adjust returns once."""
import math
from pathlib import Path

from modules.monitor import adjustment_sources as events


def enabled(root):
    # Standalone legacy fixtures/archives have neither factor evidence nor v8 books.
    # Active scheduled writers always require factors, even when the cache is lost.
    if not root:
        return False
    root = Path(root)
    return ((root/'data/market_evidence/factors').is_dir() or
            (root/'deploy/trade-adjustments@.service').is_file() or
            any((root/'data/slow_trend/research').glob('*/*.slow-8.json.gz')))


def prices(row):
    """An explicit empty adjusted vector is a rejection, never a raw fallback."""
    return row.get('qfq',row['prices'])


def vector(record,days,raw):
    if not record or not days or str(days[-1])!=record['session_date'] or len(days)!=len(raw):
        return []
    out=[events.adjust(record,d,p) for d,p in zip(days,raw)]
    if not all(out) or not math.isclose(out[-1],raw[-1],rel_tol=1.e-9):
        return []
    return out


def discontinuity(raw,adjusted):
    """Don't infer share counts across a large corporate action from a price multiplier."""
    if not adjusted or len(raw)!=len(adjusted):
        return True
    ratio=[x/y for x,y in zip(adjusted[-25:],raw[-25:])]
    return any(not .8<b/a<1.25 for a,b in zip(ratio,ratio[1:]))


def prepare(root,data,end,*,online=False):
    from modules.monitor.slow_trend import sessions,equity
    if not online and not enabled(root):
        return
    m=data['market']
    symbols=[r['symbol'] for r in data['rows']]
    if online:
        from modules.monitor.trend_follow import targets
        focus,prior=targets(root,m,end,{})
        events.refresh(root,m,end,symbols+focus+prior,limit=500,budget=145)
    records=events.load(root,m,end)
    days=sessions(m,end,60)
    for row in data['rows']:
        rec=records.get(row['symbol'])
        q=vector(rec,days,row['prices'])
        row['qfq']=q
        row['factor_checked_at']=rec.get('checked_at') if q else None
        row['volume_break']=discontinuity(row['prices'],q)
    stocks=[r for r in data['rows'] if equity(r['symbol'],r.get('name') or '',m)]
    n=sum(bool(r['qfq']) for r in stocks)
    data['counts'].update(adjusted=n,adjustment_missing=len(stocks)-n)
    data.update(price_basis='qfq',adjustment_source=events.source_label(m))
    if n<.9*len(stocks):
        raise ValueError(f'{m} too few verified adjustment series {n}/{len(stocks)}')


def panel_view(root,m,end,inputs,*,cutoff=None):
    """Only convert after original-close joins. Do not adjust a cached panel twice."""
    if not enabled(root) or inputs[6].get('qfq_required'):
        return inputs
    panel,seed,names,caps,sectors,tags,stats,evidence=inputs
    records=events.load(root,m,end,cutoff=cutoff)
    from modules.monitor.slow_trend import equity
    converted={}
    stats=stats.copy()
    stats['qfq_required']=1
    for s,bars in panel.items():
        if end not in bars or not bars[end][0]:
            continue
        if not equity(s,names.get(s,'') or '',m):
            stats['non_equity']+=1
            continue
        rec=records.get(s)
        if not rec:
            stats['missing_adjustment']+=1
            continue
        out={}
        for day,bar in bars.items():
            val=events.adjust(rec,day,bar[0],source=bar[3])
            # The first valid factor is an inclusive lower bound. Earlier prices
            # cannot be used even when the endpoint itself is unchanged.
            if val is not None:
                out[day]=(val,*bar[1:])
            elif bar[0]:
                stats['unadjustable_observations']+=1
        if end in out and out[end][0]==bars[end][0]:
            converted[s]=out
        else:
            stats['missing_adjustment']+=1
    return converted,seed,names,caps,sectors,tags,stats,evidence


def adjust_window(daily,days,relevant):
    """Use only the exit-session factor vintage for the whole evaluation path."""
    if not daily or not daily[-1] or 'factor_vintage' not in daily[-1]:
        return daily
    records=daily[-1]['factor_vintage']
    if isinstance(records,tuple):
        root,m,end,checked=records
        records=events.load(root,m,end,cutoff=checked)
    result=[]
    for day,obs in zip(days,daily,strict=True):
        if not obs:
            result.append(obs)
            continue
        values={}
        gaps=dict(obs.get('gaps',{}))
        for s,p in obs['prices'].items():
            if s not in relevant:
                continue
            v=events.adjust(records.get(s),day,p)
            if v is None:
                gaps[s]='adjustment_missing'
            else:
                values[s]=v
        result.append(dict(obs,prices=values,gaps=gaps))
    return result
