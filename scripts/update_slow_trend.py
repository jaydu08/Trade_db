"""Build a validated per-market board and atomically swap only successful results."""
import fcntl
import json
import sys
import traceback
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
load_dotenv(ROOT/'.env')
from modules.monitor.slow_trend import BJT, TIERS, gather, rank, endpoint, VERSION, REVISION, normalize_history, attach_turnover
from modules.ingestion.institutional_factor import get_institutional_change_map


def supplement_sectors(root,m,end,data):
    if m not in ('HK','US'):
        return
    from modules.ingestion import sector_overlay
    from modules.monitor.market_board import load_panel
    from modules.monitor.slow_trend import equity
    panel,_,names,_,_,_,_,_=load_panel(root,m,end)
    prices={s:series[end][0] for s,series in panel.items()
            if end in series and equity(s,names.get(s,''),m)}
    prices.update({r['symbol']:r['prices'][-1] for r in data['rows'] if r.get('prices')})
    primary=data.setdefault('sector_map',{})
    labels=sector_overlay.refresh(root,m,end,prices,primary)
    for s,label in labels.items():
        primary.setdefault(s,label)
    sector_overlay.add_labels(data['rows'],primary)
    data['counts']['classified']=sum(bool(r.get('sector')) for r in data['rows'])
    print(m,end,'additional industries',len(labels),flush=True)


def supplement_amounts(root,m,end):
    if m not in ('CN','HK'):
        return
    from modules.ingestion import session_amounts, turnover_fallback
    from modules.monitor.market_board import load_panel
    from modules.monitor.slow_trend import sessions
    # Two batches per run at most. Revisit gaps even on a no-change close.
    missing=set(sessions(m,end,40))-session_amounts.complete_days(root,m)
    result=session_amounts.collect(root,m,sorted(missing,reverse=True)[:2],timeout=100)
    panel=load_panel(root,m,end)[0]
    extra=turnover_fallback.refresh(root,m,end,panel)
    print(m,end,'cash turnover',result,'fallback',extra,flush=True)


def update(folder,m):
    from modules.monitor.forward_book import refresh_metrics
    path=folder/f'{m}.json'
    end=endpoint(m,datetime.now(BJT))
    existing=json.loads(path.read_text()) if path.exists() else {}
    if (existing.get('session_date')==str(end) and existing.get('version')==VERSION
            and (folder/'research'/m/f'{end}.{VERSION}.json.gz').exists()):
        refresh_metrics(folder,m,end)
        if m in ('US','HK'):
            from modules.ingestion.sector_overlay import due
            if due(ROOT,m,end):
                history=json.loads((folder/f'{m}.history.json').read_text())
                if history.get('session_date')==str(end):
                    supplement_sectors(ROOT,m,end,history)
        return
    cache=folder/f'{m}.history.json'
    previous=json.loads(cache.read_text()) if cache.exists() else None
    if previous and previous['market']==m and previous['session_date']==str(end):
        normalize_history(ROOT,previous)
        data=previous
    else:
        data=gather(ROOT,m,end,previous)
    data['methods_revision']=REVISION
    attach_turnover(ROOT,data,end)
    from modules.ingestion.listed_sectors import enrich, freeze_classifications
    enrich(folder,data,end)
    freeze_classifications(folder,data,end)
    try:
        supplement_sectors(ROOT,m,end,data)
    except Exception:
        traceback.print_exc()
    from modules.monitor.research_themes import enrich_clues
    enrich_clues(folder,data,end)
    from modules.monitor.equity_signals import recent
    try:
        data['tracking']=recent(folder,data)
    except (OSError,KeyError,ValueError,EOFError):
        traceback.print_exc()
        data['tracking']=dict(prior_sessions=[],by_symbol={},missing_reason='unreadable_prior_book')
    print(m,end,data['counts'],flush=True)
    capture=[]
    # When upgrading on an already published close, retain its actual evidence.
    # Existing items carry dated public filings; missing items never earn a bonus.
    carry={}
    if (existing.get('market')==m and existing.get('session_date')==str(end)
            and existing.get('version') in ('slow-4','slow-5')):
        for row in existing.get('items',[])+existing.get('swing',[])+existing.get('jump',[]):
            if row.get('inst_used') and row.get('capital_signal_items'):
                carry[row['symbol']]={'capital_signal':{'items':row['capital_signal_items'],
                                                       'score':row.get('capital_signal_score')}}
    def lookup(market,batch):
        try:
            found=get_institutional_change_map(market,batch)
        except Exception:
            found={}
        return {symbol:carry.get(symbol) or found.get(symbol) or {} for symbol in batch}
    board=rank(data,lookup,capture)
    if endpoint(m,datetime.now(BJT))!=end:
        raise ValueError('session rolled during collection')
    from modules.monitor.forward_book import freeze
    cached=cache.with_suffix('.tmp')
    # Avoid reparsing all company hints and past signals on every web request.
    visible={k:data[k] for k in ('market','session_date','counts','rows','sector_map','volume_schema','methods_revision')}
    cached.write_text(json.dumps(visible,ensure_ascii=False,allow_nan=False))
    cached.replace(cache)
    tmp=path.with_suffix('.tmp')
    tmp.write_text(json.dumps(board,ensure_ascii=False,allow_nan=False))
    tmp.replace(path)
    freeze(folder,data,board,capture)
    refresh_metrics(folder,m,end)
    try:
        from modules.monitor.long_window import supplement
        supplement(folder,m,end,data,limit=15)
    except Exception:
        traceback.print_exc()
    print(m,'published',board['counts'],flush=True)


if __name__=='__main__':
    folder=ROOT/'data/slow_trend'
    folder.mkdir(exist_ok=True,parents=True)
    failed=False
    with (folder/'update.lock').open('w') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        for market in TIERS:
            try:
                update(folder,market)
            except Exception:
                traceback.print_exc()
                failed=True
        # Supplemental sources must never hold up another market's board.
        for market in ('CN','HK'):
            try:
                supplement_amounts(ROOT,market,endpoint(market,datetime.now(BJT)))
            except Exception:
                traceback.print_exc()
    sys.exit(int(failed))
