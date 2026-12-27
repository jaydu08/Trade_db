"""Private signal-day book. First published observations only. Never reconstruct membership."""
import gzip
import json
import os
from datetime import date, datetime, timedelta
from statistics import mean

from modules.monitor.slow_trend import BJT, VERSION, trading


def freeze(folder,data,board,candidates):
    base=folder/'research'/data['market']
    base.mkdir(parents=True,exist_ok=True,mode=0o700)
    path=base/f"{data['session_date']}.{VERSION}.json.gz"
    if path.exists():
        return
    # Raw panel and normalized signal inputs, no account/position attributes.
    fields=('symbol','trend_score','score_rank','profile','components','flags','institution_evidence')
    payload=dict(version=VERSION,generated_at=board['generated_at'],data=data,
                 candidates=[{k:r.get(k) for k in fields} for r in candidates])
    tmp=path.with_suffix('.tmp')
    with gzip.open(tmp,'wt',encoding='utf8') as f:
        json.dump(payload,f,allow_nan=False,ensure_ascii=False,separators=(',',':'))
    try:
        os.link(tmp,path)
    except FileExistsError:
        pass
    finally:
        tmp.unlink(missing_ok=True)


def next_session(m,d):
    d+=timedelta(days=1)
    while not trading(m,d):
        d+=timedelta(days=1)
    return d


def prices(snapshot):
    return {row['symbol']:row['prices'][-1] for row in snapshot['data']['rows']}


def compare(snapshot, entry, exit_prices):
    """Next-session close to later close, same frozen eligible universe."""
    rows=snapshot['candidates']
    plain=[r['symbol'] for r in rows][:10]
    steady=[r['symbol'] for r in rows if r['profile']=='steady'][:10]
    members={r['symbol'] for r in rows}
    available={s for s in members if entry.get(s,0)>0 and exit_prices.get(s,0)>0}
    if not steady or not set(plain+steady)<=available:
        return dict(valid=False,expected=len(members),available=len(available))
    ret={s:100*(exit_prices[s]/entry[s]-1) for s in available}
    return dict(valid=True,expected=len(members),available=len(available),
                steady=mean(ret[s] for s in steady),reference=mean(ret[s] for s in plain),
                same_pool=mean(ret.values()) if available==members else None)


def evaluate(folder,m,horizon):
    base=folder/'research'/m
    paths={date.fromisoformat(p.name[:10]):p for p in base.glob(f'*.{VERSION}.json.gz')}
    def load(d):
        with gzip.open(paths[d],'rt',encoding='utf8') as f:
            return json.load(f)
    valid=[]
    incomplete=late=0
    for d in sorted(paths):
        start=next_session(m,d)
        finish=start
        for _ in range(horizon):
            finish=next_session(m,finish)
        if finish>max(paths):
            break
        if start not in paths or finish not in paths:
            incomplete+=1
            continue
        record=load(d)
        pub=datetime.fromisoformat(record['generated_at']).astimezone(BJT)
        # US entry close occurs on following Beijing date. Conservative cutoffs.
        deadline=datetime.combine(start,datetime.min.time(),BJT)+timedelta(hours={'US':24,'HK':12,'CN':15}[m])
        if pub>=deadline:
            late+=1
            continue
        result=compare(record,prices(load(start)),prices(load(finish)))
        if not result['valid']:
            incomplete+=1
            continue
        valid.append(result)
    return dict(horizon=horizon,stored=len(paths),complete=len(valid),incomplete=incomplete,late=late,
                full_pool=sum(r['same_pool'] is not None for r in valid),
                mean_return_pct={k:round(mean(r[k] for r in valid),3) if valid and all(r[k] is not None for r in valid) else None
                                 for k in ('steady','reference','same_pool')})


def refresh_metrics(folder, market, end):
    """Refresh once per published day, never evaluate in the serving process."""
    path=folder/f'{market}.evaluation.json'
    try:
        cached=json.loads(path.read_text())
        if cached.get('version')==VERSION and cached.get('session_date')==str(end):
            return cached
    except (OSError, ValueError):
        pass
    stats=dict(session_date=str(end),version=VERSION,
               results=[evaluate(folder,market,h) for h in (5,20)])
    tmp=path.with_suffix('.tmp')
    tmp.write_text(json.dumps(stats,allow_nan=False))
    tmp.replace(path)
    return stats
