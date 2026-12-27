"""Cross-sectional research on a fixed, dated set of completed bars. No I/O in scoring."""
from collections import defaultdict
from datetime import date
from statistics import median, mean
import json

from modules.monitor.equity_signals import leave_out
from modules.monitor.adjusted_ranking import prices as chart

RISKS = ('趋势破坏','突破失败','独立走弱','行业退潮','放量滞涨','加速过热')
CONFIRM = ('回调转强','突破确认','持续独强','趋势启动','独立走强')
ORDER = RISKS + CONFIRM + ('趋势回调','启动观察')
STAGE_FIELDS = ('stage','change','new_tags','risk_flags','peer_excess_5s_pp','peer_wins_4w',
                'defense_pp','defense_days','reasons','prior_39s_pct','return_20s_pct','long_context')
LONG_FIELDS = ('quality','source','session_date','checked_at','return_120s_pct','return_250s_pct',
               'high_gap_250s_pct','start_120s','start_250s','risk_flags','missing_reason')


def pct(a,b):
    return 100*(a/b-1)


def percentile(values,x):
    return (sum(v<x for v in values)+.5*values.count(x))/len(values)


def paths(data,rows):
    prices={a['symbol']:chart(a) for a in data['rows']}
    sectors=defaultdict(list)
    weekly={}
    daily={}
    for r in rows:
        s=r['symbol']
        p=prices[s]
        weekly[s]=[pct(p[i],p[i-5]) for i in (-1,-6,-11,-16)]
        daily[s]=[pct(p[i],p[i-1]) for i in range(-20,0)]
        if r.get('sector'):
            sectors[r['sector']].append(s)
        r.update(prior_39s_pct=pct(p[-21],p[0]),return_20s_pct=pct(p[-1],p[-21]),
                 peer_excess_5s_pp=None,peer_wins_4w=None,peer_count=0,defense_pp=None,defense_days=0)
    if not rows:
        return []
    market=[median(v) for v in list(zip(*weekly.values()))[:2]]
    losses=[sorted(t) for t in zip(*daily.values())]
    for r in rows:
        diff=[]
        for col,x in zip(losses,daily[r['symbol']]):
            if len(col)<3:
                continue
            other=leave_out(col,x)
            if other<0:
                diff.append(x-other)
        r.update(defense_days=len(diff),defense_pp=round(mean(diff),3) if len(diff)>=4 else None)
    by_sym={r['symbol']:r for r in rows}
    themes=[]
    for sector,syms in sorted(sectors.items()):
        for s in syms:
            by_sym[s]['peer_count']=len(syms)-1
        if len(syms)<5:
            continue
        cols=[sorted(c) for c in zip(*(weekly[s] for s in syms))]
        up,prev=[100*sum(x>0 for x in c)/len(c) for c in cols[:2]]
        now,old=[median(c) for c in cols[:2]]
        live=now>max(0,market[0]) and up>50
        prior=old>max(0,market[1]) and prev>50
        state='分化'
        if prior and (prev-up>=20-1e-8 or now<market[0]):
            state='退潮'
        elif live:
            state='扩散' if up-prev>=20-1e-8 else '共振'
        highs=[s for s in syms if prices[s][-1]>max(prices[s][-21:-1])]
        leaders=sorted([s for s in syms if weekly[s][0]>max(0,now)],key=lambda s:(-weekly[s][0],s))
        themes.append(dict(sector=sector,state=state,size=len(syms),up_pct=round(up,1),
            previous_up_pct=round(prev,1),excess_pp=round(now-market[0],2),
            median_pct=round(now,2),new_high_pct=round(len(highs)*100/len(syms),1),leaders=leaders[:3]))
        if len(syms)<6:
            continue
        for s in syms:
            delta=[x-leave_out(c,x) for c,x in zip(cols,weekly[s])]
            by_sym[s].update(peer_excess_5s_pp=round(delta[0],2),peer_wins_4w=sum(x>0 for x in delta))
    return sorted(themes,key=lambda t:(('扩散','共振','退潮','分化').index(t['state']),
                                       -abs(t['excess_pp']),-t['size'],t['sector']))


def select(rows):
    """Equal-length sessions across markets. No rank bonus for size, cash level or disclosure."""
    groups=defaultdict(list)
    keys=('prior_39s_pct','return_20s_pct','liquidity','risk','drawdown')
    samples={k:[r[k] for r in rows] for k in keys}
    for r in rows:
        if r.get('sector'):
            groups[r['sector']].append(r)
    selected=[]
    for raw in rows:
        r=dict(raw)
        ranks={k:percentile(samples[k],r[k]) for k in keys}
        strength=.5*(ranks['prior_39s_pct']+ranks['return_20s_pct'])
        if (ranks['liquidity']<.2 or strength<.6 or r['return_20s_pct']<=0 or min(r['return_20d'],r['return_60d'])<=0
                or not r['above'] or r['ma_gap_pct']<1 or r['high_gap_pct']< -15 or r['persistence']<.5):
            continue
        r['market_percentile']=round(100*strength,1)
        group=groups[r.get('sector')]
        if len(group)>=6:
            peer=mean(percentile([x[k] for x in group if x['symbol']!=r['symbol']],r[k])
                      for k in ('prior_39s_pct','return_20s_pct'))
            r['industry_percentile']=round(100*peer,1)
            strength=.6*strength+.4*peer
        wins=r['peer_wins_4w']
        retained=min(1,max(0,r['ex_best_pct']/r['return_20d'])) if r['return_20d']>0 else 0
        persistence=.4*r['above_days']/20+.3*retained+.3*(wins if wins is not None else r['positive_weeks'])/4
        safety=1-.6*ranks['drawdown']-.4*ranks['risk']
        if r['defense_pp'] is not None:
            safety=.8*safety+.2*min(1,max(0,.5+r['defense_pp']/4))
        # Moderate expansion saturates. No preference for extreme turnover spikes.
        activity=max(0,min(1,(r['volume_ratio']-.5)/1.0))
        components=dict(strength=40*strength,persistence=30*persistence,stability=20*safety,liquidity=10*activity)
        flags=[]
        if r['drawdown']>=.25:
            flags.append('深回撤')
        if ranks['risk']>=.9 and r['risk']>=.04:
            flags.append('高波动')
        if r['jump_days']>=3:
            flags.append('集中急涨')
        profile='swing' if flags else 'steady'
        if not flags and r['ex_best_pct']<.5*r['return_20d']:
            profile='jump'
            flags.append('单日主导')
        r.update(components={k:round(x,2) for k,x in components.items()},profile=profile,flags=flags,
                 persistence=persistence,base_score=sum(components.values()),
                 liquidity_percentile=round(100*ranks['liquidity'],1),risk_percentile=round(100*ranks['risk'],1))
        selected.append(r)
    return sorted(selected,key=lambda r:(-r['base_score'],r['symbol']))

def phase(p,v,trend,prior=()):
    """A completed close must confirm a turn. Never infer a prior alert from a missing date."""
    reasons={}
    recent=p[-1]
    ma=mean(p[-20:])
    high=max(p[-21:-1])
    baseline=median(v[-21:-1]) if v else 0
    ratio=v[-1]/baseline if baseline>0 else 0
    move=pct(recent,p[-6])
    # A break in the previous three sessions must stay above its pre-break level.
    for i in (-2,-3,-4):
        level=max(p[i-20:i])
        if p[i]<=level or (p[i]/p[i-1]<1.01 and not (i==-2 and '趋势启动' in prior)):
            continue
        if recent<level*.98:
            reasons['突破失败']=f'跌回突破位 {level:.2f} 下方'
        elif i==-2 and recent>=p[i] and '趋势启动' in prior:
            reasons['突破确认']=f'突破后守住 {level:.2f}，收盘不低于突破日'
        break
    if (recent<ma and p[-2]<mean(p[-21:-1]) and recent<min(p[-11:-1])
            and any(p[i]>=mean(p[i-19:i+1]) for i in (-5,-4,-3))
            and (trend or (p[-3]>=mean(p[-22:-2]) and p[-3]>p[-23]*1.05))
            and p[-1]<.96*max(p[-21:-1])):
        reasons['趋势破坏']='连续两日低于20日均线并创10日收盘新低'
    if ratio>=2 and -.015<=recent/p[-2]-1<=.005 and recent>=.96*high and p[-2]>p[-21]*1.08:
        reasons['放量滞涨']=f'近高位，成交量为此前20日中位数的{ratio:.1f}倍'
    if move>=15 and recent>ma*1.18 and move>pct(p[-6],p[-11]):
        reasons['加速过热']=f'5日上涨{move:.1f}%，高于20日均线{pct(recent,ma):.1f}%'
    if (v and '趋势回调' in prior and recent>max(p[-4:-1]) and recent>ma
            and v[-1]>median(v[-6:-1]) and '突破失败' not in reasons):
        reasons['回调转强']='前一交易日确认缩量回调，今天放量站上20日均线并突破前三日收盘'
    return reasons


def stamp(tags,prior,observed):
    new=[t for t in tags if t not in prior] if observed else []
    change=('unknown' if not observed else 'new' if not prior and tags else
            'changed' if set(prior)!=set(tags) else 'ongoing')
    return dict(stage=tags[0] if tags else '跟踪中',change=change,new_tags=new,
                risk_flags=[t for t in tags if t in RISKS])


def annotate(data,rows,selected,universe,tracks):
    """One row per security. Keep the complete set of tags for comparisons."""
    raw={a['symbol']:a for a in data['rows']}
    themes={t['sector']:t['state'] for t in data['themes']}
    hits={x['symbol']:x for x in universe}
    ranked={x['symbol']:x for x in selected}
    prior=tracks.get('previous',{})
    results=[]
    liquid=[r['liquidity'] for r in rows]
    for r in rows:
        s=r['symbol']
        a=raw[s]
        if a['volume'][-1]<=0:
            continue
        last=prior.get(s,[])
        p=chart(a)
        move=r['return_5s']
        vol=r['turnover_5v20']
        peer=r['peer_excess_5s_pp']
        z=r['residual_z']
        known=s in tracks.get('shown',()) or any(t in CONFIRM+('趋势回调',) for t in last)
        reasons=phase(p,None if a.get('volume_break') else a['volume'],known,last)
        if '趋势破坏' in reasons and not known and (peer is None or peer> -2):
            reasons.pop('趋势破坏')
        if (themes.get(r['sector'])=='退潮' and move<0 and (s in ranked or last or s in tracks.get('shown',()))):
            reasons['行业退潮']='行业由共振转弱，个股近5日下跌'
        base=hits.get(s,{}).get('tags',[])
        if '趋势启动' in base:
            reasons['趋势启动']='放量突破前20日收盘高点，5日强度跃升'
        if '趋势回调' in base:
            reasons['趋势回调']='中期领先，近5日缩量回落，尚待转强'
        for tag in ('独立走强','独立走弱'):
            if tag in base:
                reasons[tag]=f'扣除同池和同行影响后，5日残差 {z:+.2f}σ'
        if percentile(liquid,r['liquidity'])>=.2 and vol:
            if (r['peer_wins_4w']==4 and peer>=2 and move>0 and r['return_20s_pct']>0
                    and z is not None and z>=1):
                reasons['持续独强']='连续4个五交易日窗口均跑赢同行，最近5日残差为正'
            if ('趋势启动' not in reasons and abs(r['prior_40s'])<=15 and 1.1<=vol<=2.5
                    and max(p[-21:-1])*.98<=p[-1]<=max(p[-21:-1]) and move>0
                    and (peer is None or peer>0) and r['return_5s']>r['previous_5s']):
                reasons['启动观察']='温和放量，距前20日收盘高点不超过2%，尚未突破'
        tags=[t for t in ORDER if t in reasons]
        info=stamp(tags,last,s in prior)
        info['reasons']=[reasons[t] for t in tags]
        info['tags']=tags
        if s in ranked:
            ranked[s].update(info)
            if not tags:
                ranked[s]['stage']={'steady':'持续强势','jump':'单日主导','swing':'高波动'}[ranked[s]['profile']]
        r.update(info)
        if s in ranked:
            r['stage']=ranked[s]['stage']
        if not tags:
            continue
        row={k:r[k] for k in STAGE_FIELDS if k in r}
        row.update(symbol=s,name=r['name'][:64],sector=r['sector'],price=r['price'],tags=tags,
                   return_20d=round(r['return_20d'],2),return_60d=round(r['return_60d'],2),
                   return_5s=round(move,2),relative_rank_change_pp=r.get('relative_rank_change_pp'),
                   volume_ratio=round(vol,2) if vol else None,high_gap_pct=round(r['high_gap_pct'],2),
                   residual_z=z)
        results.append(row)
    return sorted(results,key=lambda r:(not bool(r['new_tags']),ORDER.index(r['stage']),
                                         -abs(r['residual_z'] or 0),r['symbol']))


def digest(root,m,day):
    """Never issue standalone sends. Suppress first-run, gaps and repeat transitions."""
    from modules.market_sessions import archive_trading_day
    from modules.monitor.slow_trend import VERSION
    from modules.monitor.forward_book import frozen_session, publication
    session=archive_trading_day(m,date.fromisoformat(str(day)))
    if not session:
        return []
    folder=root/'data/slow_trend'
    book=frozen_session(folder,m,session)
    if not book or book['version']!=VERSION or not book.get('publication'):
        return []
    board,_=publication(book)
    if json.loads((folder/f'{m}.json').read_text())!=board:
        return []
    lines=[]
    for row in board['signals']:
        if row.get('change') not in ('changed','new'):
            continue
        tag=next((t for t in row.get('new_tags',[]) if t in RISKS+CONFIRM and
                  t not in book['data'].get('tracking',{}).get('cooldown',{}).get(row['symbol'],[])),None)
        if tag and (not row.get('risk_flags') or tag in RISKS):
            lines.append(f"· {row['symbol']} {tag}  5日 {row['return_5s']:+.1f}%")
        if len(lines)==3:
            break
    return ['', '📍 趋势变化', *lines] if lines else []
