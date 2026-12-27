"""Build a validated per-market board and atomically swap only successful results."""
import fcntl
import json
import sys
import traceback
from datetime import datetime
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
if __name__=='__main__':
    from dotenv import load_dotenv
    load_dotenv(ROOT/'.env')
from modules.monitor.slow_trend import BJT, TIERS, gather, rank, endpoint, VERSION, REVISION, normalize_history, attach_turnover
from modules.monitor import forward_book


def _fetch_institutional(market,batch):
    # Recovery and same-close upgrades do not initialize provider clients.
    from modules.ingestion.institutional_factor import get_institutional_change_map
    return get_institutional_change_map(market,batch)


def _details(board, history):
    try:
        from modules.monitor.risk_details import publish
        publish(ROOT, board, history)
    except Exception:
        traceback.print_exc()


def _publish(folder,m,end,book):
    """Only the verified first writer may publish. Retry replays it without ranking."""
    path=folder/f'{m}.json'
    cache=folder/f'{m}.history.json'
    pair=forward_book.publication(book)
    if pair is None:
        # Legacy freezes lack the UI payload. Do not invent evidence or replace them.
        board=json.loads(path.read_text())
        history=json.loads(cache.read_text())
        forward_book.check_display(book,board)
        if (history.get('market')!=m or history.get('session_date')!=str(end)
                or board.get('signals',[])!=book['data'].get('signals',[])
                or len(history['rows'])!=len(book['data']['rows'])
                or any(any(a.get(k)!=v for k,v in b.items())
                       for a,b in zip(history['rows'],book['data']['rows']))):
            raise ValueError('unmatched legacy frozen history')
        return board,history
    board,history=pair
    # Stage both payloads before exposing either. The board is the final visible
    # marker. A crash between renames is repaired from the same immutable gzip.
    staged=[]
    try:
        for target,value in ((cache,history),(path,board)):
            raw=json.dumps(value,ensure_ascii=False,allow_nan=False,separators=(',',':')).encode()
            if not target.exists() or target.read_bytes()!=raw:
                tmp=target.with_suffix('.tmp')
                staged.append((tmp,target))
                tmp.write_bytes(raw)
        if endpoint(m,datetime.now(BJT))!=end:
            raise ValueError('session rolled before publication')
        for tmp,target in staged:
            tmp.replace(target)
    finally:
        for tmp,_ in staged:
            tmp.unlink(missing_ok=True)
    return pair


def _proofs(folder,m,end,existing):
    last=forward_book.frozen_session(folder,m,end,'slow-7')
    if last is not None:
        if existing.get('version')=='slow-7' and forward_book.publication(last)[0]!=existing:
            raise ValueError('slow-7 display differs from publication')
        return {r['symbol']:r.get('institution_evidence') for r in last['candidates']}
    if existing.get('version')=='slow-7' and existing.get('session_date')==str(end):
        raise ValueError('missing original slow-7 book')
    prev=forward_book.frozen_session(folder,m,end,'slow-6')
    if prev is not None:
        if existing.get('version')=='slow-6' and forward_book.publication(prev)[0]!=existing:
            raise ValueError('slow-6 display differs from publication')
        return {r['symbol']:r.get('institution_evidence') for r in prev['candidates']}
    if existing.get('version')=='slow-6' and existing.get('session_date')==str(end):
        raise ValueError('missing original slow-6 book')
    prior=forward_book.frozen_session(folder,m,end,'slow-5')
    if prior is None:
        if existing.get('version')=='slow-5' and existing.get('session_date')==str(end):
            raise ValueError('missing original slow-5 book')
        return None
    if (existing.get('version')=='slow-5' and existing.get('session_date')==str(end)
            and (existing.get('market')!=m or existing.get('generated_at')!=prior.get('generated_at'))):
        raise ValueError('mismatched slow-5 display and evidence')
    proofs={r['symbol']:r.get('institution_evidence') for r in prior['candidates']}
    if len(proofs)!=len(prior['candidates']):
        raise ValueError('duplicate slow-5 candidate')
    return proofs


def _carry_display(board,existing):
    """Retain disclosed holdings chips after scoring. Never feed them back into rank."""
    if (existing.get('version') not in ('slow-5','slow-6','slow-7') or existing.get('market')!=board['market']
            or existing.get('session_date')!=board['session_date']):
        return
    groups=('items','jump','swing')
    previous={r['symbol']:r for g in groups for r in existing.get(g,[])}
    for group in groups:
        for row in board[group]:
            old=previous.get(row['symbol'],{})
            for k,v in old.items():
                if (k.startswith('inst_') and k!='inst_used') or k in (
                        'capital_signal_items','capital_signal_score','capital_signal_coverage'):
                    row[k]=v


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


def update(folder,m,*,online=False):
    path=folder/f'{m}.json'
    end=endpoint(m,datetime.now(BJT))
    if m=='US':
        # Import archived evidence even on a no-change close. Never rescore a freeze.
        from modules.ingestion.us_turnover import sync_archives
        try:
            sync_archives(ROOT,end)
        except Exception:
            traceback.print_exc()
    book=forward_book.frozen_session(folder,m,end)
    if book is not None:
        board,history=_publish(folder,m,end,book)
        _details(board,history)
        forward_book.refresh_metrics(folder,m,end)
        if m in ('US','HK'):
            from modules.ingestion.sector_overlay import due
            if due(ROOT,m,end):
                supplement_sectors(ROOT,m,end,history)
        return
    existing=json.loads(path.read_text()) if path.exists() else {}
    if existing.get('session_date')==str(end) and existing.get('version')==VERSION:
        raise ValueError('published board missing its original freeze')
    proofs=_proofs(folder,m,end,existing)
    cache=folder/f'{m}.history.json'
    previous=json.loads(cache.read_text()) if cache.exists() else None
    if previous and previous['market']==m and previous['session_date']==str(end):
        if proofs is not None and m=='CN' and previous.get('volume_schema')!='shares-v2':
            raise ValueError('CN migration requires validated shares-v2 history')
        if previous.get('volume_schema')!='shares-v2':
            normalize_history(ROOT,previous)
        data=previous
    elif proofs is not None:
        raise ValueError('migration requires aligned local history')
    else:
        data=gather(ROOT,m,end,previous)
    data['methods_revision']=REVISION if m!='US' else REVISION+'-usd-v1'
    attach_turnover(ROOT,data,end)
    from modules.ingestion.listed_sectors import enrich, freeze_classifications
    if proofs is None:
        enrich(folder,data,end)
    freeze_classifications(folder,data,end)
    if proofs is not None:
        if m in ('US','HK'):
            from modules.ingestion import sector_overlay
            primary=data['sector_map']
            for s,label in sector_overlay.read(ROOT,m,end).items():
                primary.setdefault(s,label)
            sector_overlay.add_labels(data['rows'],primary)
            data['counts']['classified']=sum(bool(r.get('sector')) for r in data['rows'])
    else:
        try:
            supplement_sectors(ROOT,m,end,data)
        except Exception:
            traceback.print_exc()
    from modules.monitor.research_themes import enrich_clues
    enrich_clues(folder,data,end)
    from modules.monitor.adjusted_ranking import prepare
    prepare(ROOT,data,end,online=online)
    from modules.monitor.equity_signals import recent
    try:
        data['tracking']=recent(folder,data)
    except (OSError,KeyError,ValueError,EOFError):
        traceback.print_exc()
        data['tracking']=dict(prior_sessions=[],by_symbol={},missing_reason='unreadable_prior_book')
    print(m,end,data['counts'],flush=True)
    capture=[]
    # Pre-v5 archives did not freeze every candidate's ownership proof.
    carry={}
    if (existing.get('market')==m and existing.get('session_date')==str(end)
            and existing.get('version')=='slow-4'):
        for row in existing.get('items',[])+existing.get('swing',[])+existing.get('jump',[]):
            if row.get('inst_used') and row.get('capital_signal_items'):
                carry[row['symbol']]={'capital_signal':{'items':row['capital_signal_items'],
                                                       'score':row.get('capital_signal_score')}}
    def lookup(market,batch):
        if proofs is not None:
            return carry
        try:
            found=_fetch_institutional(market,batch)
        except Exception:
            found={}
        return {symbol:carry.get(symbol) or found.get(symbol) or {} for symbol in batch}
    from modules.monitor import trend_follow
    data['follow']=[r['symbol'] for r in data['rows']]
    board=rank(data,lookup,capture,frozen_proofs=proofs)
    trend_follow.attach(ROOT,data,end,board,online=online)
    if proofs is not None:
        _carry_display(board,existing)
    if endpoint(m,datetime.now(BJT))!=end:
        raise ValueError('session rolled during collection')
    forward_book.freeze(folder,data,board,capture,publish=True)
    book=forward_book.frozen_session(folder,m,end)
    if book is None:
        raise ValueError('freeze did not create a session')
    board,data=_publish(folder,m,end,book)
    _details(board,data)
    forward_book.refresh_metrics(folder,m,end)
    print(m,'published',board['counts'],flush=True)
    if proofs is not None:
        return
    try:
        from modules.monitor.long_window import supplement
        supplement(folder,m,end,data,limit=15)
    except Exception:
        traceback.print_exc()


if __name__=='__main__':
    folder=ROOT/'data/slow_trend'
    folder.mkdir(exist_ok=True,parents=True)
    failed=False
    with (folder/'update.lock').open('w') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        for market in TIERS:
            try:
                update(folder,market,online=True)
            except Exception:
                traceback.print_exc()
                failed=True
        # Supplemental sources must never hold up another market's board.
        for market in ('CN','HK'):
            try:
                supplement_amounts(ROOT,market,endpoint(market,datetime.now(BJT)))
            except Exception:
                traceback.print_exc()
        try:
            from modules.ingestion.us_turnover import supplement as supplement_us_cash
            history=json.loads((folder/'US.history.json').read_text())
            print('US turnover',supplement_us_cash(ROOT,history,endpoint('US',datetime.now(BJT))),flush=True)
        except Exception:
            traceback.print_exc()
        try:
            from modules.ingestion.us_window import refresh
            print('US historical closes',refresh(ROOT,endpoint('US',datetime.now(BJT))),flush=True)
        except Exception:
            traceback.print_exc()
    sys.exit(int(failed))
