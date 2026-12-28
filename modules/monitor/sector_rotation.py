"""Compare adjacent, non-overlapping return windows on one fixed cohort.

Labels are frozen at the report cutoff. The prior window describes the same
companies retrospectively and is not an earlier published ranking.
"""
from collections import Counter, defaultdict
from datetime import date, timedelta
from math import isfinite
from statistics import median

from modules.monitor.market_board import period_base
from modules.monitor.slow_trend import equity, trading, sessions


MIN_MARKET = 10
MIN_SECTOR = 5
MIN_OVERLAP = .60
ORDER = ('新共振', '强化', '退潮', '分化', '持续', '未共振', '样本不足')


def _move(series, start, end, dates):
    """Use the close board's endpoint requirement and corporate action guard."""
    if start not in series or end not in series:
        return None
    first, last = series[start][0], series[end][0]
    if not (first and last and first>0 and last>0 and isfinite(first) and isfinite(last)):
        return None
    prev = first
    for day in dates:
        if start < day <= end:
            price = series[day][0]
            if price is None:
                continue
            if not .52 < price / prev < 1.9:
                return None
            prev = price
    return round(100*(last/first-1), 3)


def _label(entry, end):
    if not entry or not entry[0]:
        return None
    label, provider, stamp = entry
    if stamp or str(provider).startswith('iShares '):
        try:
            age = (end-date.fromisoformat(stamp)).days
        except (ValueError, TypeError):
            return None
        if age < 0 or (str(provider).startswith('iShares ') and age > 10):
            return None
    return label


def _state(current, previous, breadth, excess):
    if not current:
        return '退潮' if previous else '未共振'
    if not previous:
        return '新共振'
    if breadth > 0 and excess > 0:
        return '强化'
    if breadth < 0 or excess < 0:
        return '分化'
    return '持续'


def _group(label, values, total, current_mid, prior_mid):
    n = len(values)
    reason = ('insufficient_matched_market' if current_mid is None else
              'fewer_than_five_matched' if n < MIN_SECTOR else
              'low_sector_overlap' if n / total < MIN_OVERLAP else None)
    row = dict(name=label, count=n, current_count=total, coverage_pct=round(100*n/total, 1),
               missing_reason=reason, quality='missing' if reason else 'ok')
    if reason:
        return dict(row, state='样本不足', up=None, previous_up=None, up_pct=None,
                    previous_up_pct=None, breadth_change_pp=None, median_pct=None,
                    previous_median_pct=None, excess_pp=None, previous_excess_pp=None,
                    excess_change_pp=None)
    now, before = zip(*values)
    up, prior_up = sum(x>0 for x in now), sum(x>0 for x in before)
    mid, old_mid = median(now), median(before)
    excess, old_excess = mid-current_mid, old_mid-prior_mid
    delta = round(excess-old_excess, 2)
    current = up > n/2 and mid > max(0,current_mid)
    previous = prior_up > n/2 and old_mid > max(0,prior_mid)
    return dict(row, state=_state(current, previous, up-prior_up, delta),
                up=up, previous_up=prior_up, up_pct=round(100*up/n, 2),
                previous_up_pct=round(100*prior_up/n, 2),
                breadth_change_pp=round(100*(up-prior_up)/n, 2),
                median_pct=round(mid, 2), previous_median_pct=round(old_mid, 2),
                excess_pp=round(excess, 2), previous_excess_pp=round(old_excess, 2),
                excess_change_pp=delta)


def sector_rotation(market, panel, sectors, names, end, days, *, interactive=False, universe=None):
    """Use the same local-session dates and signed returns for sectors and market."""
    if days < 1 or market not in ('CN','HK','US'):
        raise ValueError('invalid rotation window or market')
    result = dict(market=market, window_days=days, session_date=str(end), baseline_date=None,
                  previous_baseline_date=None, valid=0, classified=0, matched=0, matched_pct=None,
                  market_median_pct=None, previous_market_median_pct=None,
                  groups=[], quality='missing', missing_reason='calendar_unavailable')
    try:
        if not trading(market, end):
            return dict(result, missing_reason='not_a_session')
        base = period_base(market,end,days)
        prior = period_base(market,base,days)
    except ValueError:
        return result
    result.update(baseline_date=str(base), previous_baseline_date=str(prior))

    totals = Counter()
    common = defaultdict(list)
    current, previous = [], []
    amounts=defaultdict(list)
    sources=Counter()
    filled=Counter()
    highs=defaultdict(list)
    gainers=defaultdict(list)
    if interactive:
        history=[base+timedelta(days=i) for i in range((end-base).days+1)
                 if trading(market,base+timedelta(days=i))]
        result['high_sessions']=len(history)-1
    else:
        history=sessions(market,end,21)
    if universe is not None:
        for symbol in universe:
            label=_label(sectors.get(symbol),end)
            if label:
                totals[label]+=1
    current_classified=0
    for symbol, series in panel.items():
        if end not in series or base not in series or (universe is None and not equity(symbol,names.get(symbol,''),market)):
            continue
        dates = sorted(d for d in series if prior < d <= end)
        move = _move(series,base,end,dates)
        if move is None:
            continue
        result['valid'] += 1
        sector = _label(sectors.get(symbol),end)
        if sector:
            current_classified+=1
            if universe is None:
                totals[sector] += 1
        old = _move(series,prior,base,dates)
        if old is None:
            continue
        # Unclassified, flat and declining stocks still contribute to both market medians.
        if market=='US':
            for provider in {series[d][3] for d in (base,prior) if len(series[d])>3 and
                             series[d][3] in ('Yahoo US daily','Tencent US daily')}:
                filled[provider]+=1
        current.append(move)
        previous.append(old)
        if sector:
            common[sector].append((move,old))
            if interactive and move>0:
                gainers[sector].append(dict(symbol=symbol,name=names.get(symbol) or None,change=move))
            # End-session turnover shares use only securities priced on both closes.
            if len(series[end])>1 and len(series[base])>1:
                a,b=series[end][1],series[base][1]
                if all(isinstance(v,(int,float)) and isfinite(v) and v>0 for v in (a,b)):
                    amounts[sector].append((a,b))
                    for bar in (series[end],series[base]):
                        sources[bar[4] if len(bar)>4 else 'existing_panel']+=1
            p=[series[d][0] for d in history if d in series]
            if len(p)==len(history) and len(p)>1 and all(p) and all(.52<y/x<1.9 for x,y in zip(p,p[1:])):
                highs[sector].append(symbol if p[-1]>max(p[:-1]) else None)
    n = len(current)
    valid = result['valid']
    count = current_classified
    result.update(classified=count, supplemented_by_source=dict(filled), matched=n, matched_pct=round(100*n/valid,1) if valid else None)
    mid, old_mid = (median(current),median(previous)) if n >= MIN_MARKET else (None,None)
    if mid is not None:
        result.update(market_median_pct=round(mid,2), previous_market_median_pct=round(old_mid,2))
    rows = [_group(name, common[name], total, mid, old_mid) for name,total in totals.items()]
    amount_n=sum(map(len,amounts.values()))
    total_now=sum(x for v in amounts.values() for x,_ in v)
    total_then=sum(x for v in amounts.values() for _,x in v)
    result.update(paired_amount_count=amount_n,amount_observations_by_source=dict(sources),
                  paired_amount_eligible=sum(map(len,common.values())),
                  amount_currency={'CN':'CNY','HK':'HKD','US':'USD'}[market])
    for row in rows:
        name=row['name']
        pairs=amounts[name]
        values=highs[name]
        prefix='high' if interactive else 'high20'
        if interactive and (days>=60 or universe is not None) and row['missing_reason']=='low_sector_overlap':
            # Descriptive subset only. Do not assign a directional state.
            subset=_group(name,common[name],row['count'],mid,old_mid)
            row.update({k:subset[k] for k in ('up','previous_up','up_pct','previous_up_pct',
                       'median_pct','previous_median_pct','breadth_change_pp','excess_pp',
                       'previous_excess_pp','excess_change_pp')},state='仅观察',quality='partial')
        row.update(amount_count=len(pairs),amount_share_pct=None,amount_share_change_pp=None)
        row[prefix+'_count']=len(values)
        row[prefix+'_breakouts']=None
        if row['state']=='样本不足':
            continue
        if interactive:
            row['gainers']=sorted(gainers[name],key=lambda x:(-x['change'],x['symbol']))
        if (len(pairs)>=5 and len(pairs)>=MIN_OVERLAP*row['count']
                and amount_n>=max(10,MIN_OVERLAP*sum(map(len,common.values())))):
            share=100*sum(x for x,_ in pairs)/total_now
            old=100*sum(y for _,y in pairs)/total_then
            row.update(amount_share_pct=round(share,2),amount_share_change_pp=round(share-old,2))
        if len(values)>=5 and len(values)>=MIN_OVERLAP*row['count']:
            members = [{'symbol': s, 'name': names.get(s) or None}
                       for s in sorted(v for v in values if v is not None)]
            row[prefix+'_breakouts']=len(members)
            row[prefix+'_members']=members
    rows.sort(key=lambda r:((ORDER+('仅观察',)).index(r['state']), -abs(r['excess_change_pp'] or 0), -r['count'], r['name']))
    usable = sum(r['quality']=='ok' for r in rows)
    reason = ('insufficient_matched_market' if n < MIN_MARKET else
              'no_comparable_sectors' if not usable else
              'low_market_overlap' if n/valid < MIN_OVERLAP else
              'partial_classification_or_overlap' if count < valid or n < valid or usable < len(rows) else None)
    if interactive and not usable and any(r['state']=='仅观察' for r in rows):
        usable=True
        reason='low_sector_overlap'
    if universe is not None:
        result.update(universe_count=len(universe), assigned=sum(totals.values()))
        if n<len(universe):
            reason=reason or 'partial_directory'
    result.update(groups=rows, quality='missing' if not usable else 'partial' if reason else 'ok',
                  missing_reason=reason)
    return result
