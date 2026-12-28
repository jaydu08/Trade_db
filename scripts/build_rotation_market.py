"""Materialize broad rotation outside the web and alert workers."""
from collections import Counter
from datetime import date, datetime
from pathlib import Path
import fcntl
import gc
import json
import math
import sys
import time

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from scripts.rotation_universe import BASE, read, write
from modules.monitor import market_board as mb, slow_trend as st
from modules.monitor.rotation_catalog import INDUSTRY
from modules.monitor.sector_rotation import sector_rotation, _move
from modules.ingestion.listed_sectors import _local_metadata

SECTORS={
    'Producer Manufacturing':'生产制造','Electronic Technology':'电子科技',
    'Process Industries':'加工工业','Health Technology':'医疗科技',
    'Technology Services':'科技服务','Non-Energy Minerals':'非能源矿业',
    'Finance':'金融与地产','Consumer Durables':'耐用消费品',
    'Consumer Non-Durables':'非耐用消费品','Commercial Services':'商业服务',
    'Industrial Services':'工业服务','Transportation':'交通运输',
    'Utilities':'公用事业','Distribution Services':'分销服务',
    'Retail Trade':'零售','Consumer Services':'消费服务','Energy Minerals':'能源矿业',
    'Communications':'通信','Health Services':'医疗服务','Miscellaneous':'综合','Government':'公共机构'
}


def classifications(root,m,end,rows):
    primary,detail={},{}
    local,sub={},{}
    if m=='CN':
        local,sub,_=_local_metadata(root/'data/meta.db',m,end)
    for s,r in rows.items():
        label=local.get(s)
        parent=label[0] if label else SECTORS.get(r.get('sector'),r.get('sector'))
        leaf=sub.get(s,{}).get('subindustry') or INDUSTRY.get(r.get('industry'),r.get('industry'))
        if parent:
            primary[s]=(parent,'local' if label else r.get('sector_source','TradingView'),str(end))
        if leaf:
            detail[s]=(leaf,'directory',str(end))
    return primary,detail


from functools import lru_cache


@lru_cache(maxsize=512)
def session(raw):
    return date.fromisoformat(raw)


def series(row,s,info,end):
    if (row.get('symbol')!=s or row.get('venue')!=info['venue'] or row.get('end')!=str(end)
            or not row.get('prices') or str(end) not in row['prices']):
        return {}
    if info.get('day')==str(end) and info.get('close') and not math.isclose(
            row['prices'][str(end)],info['close'],rel_tol=.001,abs_tol=.0001):
        return {}
    return {session(k):(v,row.get('amounts',{}).get(k)) for k,v in row['prices'].items()
            if k<=str(end) and math.isfinite(v) and v>0}


def build(m):
    folder=BASE/m
    directory=read(folder/'directory.json')
    end=st.endpoint(m,datetime.now(st.BJT))
    if directory.get('end')!=str(end):
        print(m,'awaiting directory',end,flush=True)
        return
    rows=directory['rows']
    last=folder/'board-7.json'
    if last.is_file() and (folder/'board-90.json').exists():
        updated=max([p.stat().st_mtime for p in folder.glob('*.json') if not p.name.startswith('board-')],default=0)
        if last.stat().st_mtime>updated and last.stat().st_mtime>Path(__file__).stat().st_mtime and time.time()-last.stat().st_mtime<1800:
            return
    primary,detail=classifications(ROOT,m,end,rows)
    names={s:v['name'] for s,v in rows.items()}
    inputs=mb.panel_view(ROOT,m,end,mb.load_panel(ROOT,m,end))
    panel={}
    origins=Counter()
    for s,info in rows.items():
        raw=read(folder/(s+'.json'))
        bars=series(raw,s,info,end)
        existing=inputs[0].get(s,{})
        if (existing and inputs[6].get('qfq_required') and end in existing and
                (not info.get('close') or info.get('day')!=str(end) or
                 math.isclose(existing[end][0],info['close'],rel_tol=.001,abs_tol=.0001))):
            if not bars or (len(existing)>len(bars) and len(bars)<100):
                bars=existing
                origins['Trend qfq']+=1
            elif bars:
                origins[raw['source']]+=1
        elif bars:
            origins[raw['source']]+=1
        if bars:
            panel[s]=bars
    del inputs
    if last.exists():
        previous=read(last)
        if previous.get('session_date')!=str(end) and len(panel)<.75*previous.get('priced',0):
            print(m,'building next close',end,len(panel),flush=True)
            return
        del previous
    if m in ('CN','HK'):
        from modules.ingestion import session_amounts
        days={end}|{mb.period_base(m,end,n) for n in (3,7,14,30,60,90)}
        session_amounts.overlay(ROOT,m,panel,days,None,Counter())
    for n in (3,7,14,30,60,90):
        def view(labels):
            return sector_rotation(m,panel,labels,names,end,n,interactive=True,universe=rows)
        data=view(primary)
        data['detail']=view(detail)
        base=date.fromisoformat(data['baseline_date'])
        prior=date.fromisoformat(data['previous_baseline_date'])
        members=[]
        for s,info in rows.items():
            bars=panel.get(s,{})
            days=sorted(d for d in bars if prior<d<=end)
            move=_move(bars,base,end,days)
            old=_move(bars,prior,base,days)
            reason=('无当日有效收盘' if info.get('day') and info['day']<str(end) and not bars
                    else '日线待补或未核验' if end not in bars else '本期历史不足或不连续' if move is None
                    else '前期历史不足或不连续' if old is None else '')
            members.append([s,names[s],primary.get(s,[None])[0],detail.get(s,[None])[0],move,reason])
        assert sum(not x[-1] for x in members)==data['matched']
        data.update(inventory=members,sources=dict(origins),built_at=time.time(),
                    catalog_at=directory['checked'],priced=len(panel))
        write(folder/f'board-{n}.json',data)
        print(m,n,len(rows),len(panel),data['matched'],len(primary),len(detail),flush=True)
        del data,members


if __name__=='__main__':
    BASE.mkdir(exist_ok=True,parents=True)
    with (BASE/'publish.lock').open('w') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        failed=False
        for market in sys.argv[1:] or ('CN','HK','US'):
            try:
                build(market)
            except Exception:
                import logging
                logging.exception('rotation build failed %s',market)
                failed=True
            gc.collect()
        if failed:
            sys.exit(1)
