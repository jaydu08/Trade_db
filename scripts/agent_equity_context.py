"""Public point-in-time equity context. Reads only dated market data, no network."""
from collections import Counter, defaultdict
from datetime import date, datetime
import hashlib
import json
import logging
import math
from statistics import median

from modules.monitor.adjusted_ranking import panel_view
from modules.monitor.market_board import VENUES, close_board, load_panel, peer_stats, period_base
from modules.monitor.sector_rotation import sector_rotation
from modules.monitor.equity_signals import TAGS
from modules.monitor.trend_stages import STAGE_FIELDS, LONG_FIELDS
from modules.monitor.slow_trend import BJT, VERSION, canonical, endpoint, equity, shortlist

ROOT_PATH = 'agent/v1/equity_context'
FOLDERS = {1:'history', 7:'weekly', 30:'monthly'}
PERIODS = {1:'daily', 7:'weekly', 30:'monthly'}
MAX_DETAIL = 600_000
LOG = logging.getLogger(__name__)
GUIDE = ('先看 focus_risks、变化和行业扩散，分清启动观察、确认、回调和重新走强。'
         'change=unknown 不声称首次触发。核实催化和失效风险。财报与指引优先核对公司公告，区分管理层调整指引与分析师预期变化，缺少同口径前值时不推断盈利上修。cross_market_clues 仅提示多地同主题，不能推断因果。'
         '按市场查 rotation 同成分行业变化、signals 和 signal_history，结合 by_symbol 同行超额及 slow_trend 稳步、跳涨、高波动三组。'
         '同行超额只是相对表现，不能单独归因为公司事件。行业、样本或起止日不齐时不要推断。')


def encode(obj):
    return (json.dumps(obj,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode()


def relative_path(days, day):
    return f'{ROOT_PATH}/{FOLDERS[days]}/{date.fromisoformat(day)}.json'


def frozen(root, m, end, cutoff):
    path=root/'data/slow_trend/research'/m/f'{end}.{VERSION}.json.gz'
    if not path.exists():
        return None,'no_frozen_board_for_session'
    from modules.monitor.forward_book import frozen_session, publication
    book=frozen_session(root/'data/slow_trend',m,end)
    if 'publication' in book:
        board,_=publication(book)
        visible=json.loads((root/'data/slow_trend'/f'{m}.json').read_text())
        if visible!=board:
            return None,'pending_verified_board_publication'
    data=book['data']
    stamp=datetime.fromisoformat(book['generated_at'])
    if (book['version']!=VERSION or data['market']!=m or data['session_date']!=str(end)
            or stamp.tzinfo is None or stamp>cutoff or endpoint(m,stamp)!=end):
        return None,'signal_version_session_or_cutoff_mismatch'
    from modules.ingestion.sector_overlay import verified
    for label,source,asof in data.get('sector_map',{}).values():
        if not label:
            return None,'unverified_sector_source'
        if m=='CN':
            if source!='本地行业映射':
                return None,'unverified_sector_source'
        elif not verified(m,source,asof,end):
            return None,'sector_classification_out_of_window'
    for row in data['rows']:
        if not row.get('sector'):
            continue
        if m=='CN':
            if row.get('sector_source')!='本地行业映射':
                return None,'unverified_sector_source'
        else:
            if not verified(m,row.get('sector_source'),row.get('sector_asof'),end):
                return None,'sector_classification_out_of_window'
    return book,None


def stage_fields(row):
    result={k:row[k] for k in STAGE_FIELDS if k in row and k!='long_context'}
    if row.get('long_context'):
        info=row['long_context']
        fields=LONG_FIELDS if info.get('quality')!='missing' else ('quality','missing_reason')
        result['long_context']={k:info[k] for k in fields if k in info}
    return result


def public_slow(book):
    # Reconstruct explanatory fields from the exact frozen inputs. Never enrich again.
    rows={r['symbol']:r for r in shortlist(book['data'])}
    visible={r['symbol']:r for k in ('items','jump','swing') for r in book.get('publication',{}).get(k,[])}
    groups={'steady':[], 'jump':[], 'swing':[]}
    seen=set()
    totals=dict.fromkeys(groups,0)
    for item in book['candidates']:
        symbol,group=item['symbol'],item['profile']
        if group not in groups or symbol in seen or symbol not in rows:
            raise ValueError('unmatched frozen candidate')
        seen.add(symbol)
        r=rows[symbol]
        totals[group]+=1
        if totals[group]>10:
            continue
        proof=item.get('institution_evidence')
        flags=[x for x in item['flags'] if x in ('深回撤','高波动','集中急涨','单日主导')]
        groups[group].append(dict(
            rank=totals[group],symbol=symbol,name=r['name'][:64],sector=r.get('sector'),
            trend_score=item['trend_score'],overall_rank=item['score_rank'],risk_flags=flags,
            return_20d_pct=round(r['return_20d'],2),return_60d_pct=round(r['return_60d'],2),
            baseline_dates=r['baseline_dates'],market_percentile=r['market_percentile'],
            industry_percentile=r.get('industry_percentile'),peer_count=r['peer_count'],
            liquidity_percentile=r['liquidity_percentile'],above_ma20_sessions=r['above_days'],
            liquidity_basis=r['liquidity_basis'],turnover_ratio_basis=r['turnover_ratio_basis'],
            max_drawdown_40_sessions_pct=round(100*r['drawdown'],2),
            ex_best_pct=round(r['ex_best_pct'],2),best_day_pct=round(r['best_day_pct'],2),
            positive_weeks=r['positive_weeks'],legacy_rank=item.get('legacy_rank'),
            institution_scored=False,
            institution_asof=str(date.fromisoformat(proof['asof'])) if proof else None))
        extra=stage_fields(visible.get(symbol,{}))
        extra['risk_flags']=list(dict.fromkeys(flags+extra.get('risk_flags',[])))
        groups[group][-1].update(extra)
    if book['data']['market']=='US':
        # Only describe inputs actually used in this version's first publication.
        source_rows={r['symbol']:r for r in book['data']['rows']}
        for group in groups.values():
            for r in group:
                sources=source_rows[r['symbol']].get('cash_provider') or []
                r['observed_usd_sessions_by_source']=dict(Counter(s for s in sources[-40:] if s))
    return dict(version=VERSION,price_basis=book['data'].get('price_basis'),
                adjustment_source=book['data'].get('adjustment_source'),methods_revision=book['data'].get('methods_revision'),session_date=book['data']['session_date'],
                generated_at=book['generated_at'],eligible=totals,**groups)


def targets(snapshot,m,end,base,days):
    if days==1:
        rows=list(snapshot.get('trend_selected') or [])
        scan=snapshot.get('market_anomalies') or snapshot.get('anomalies') or {}
        for key in ('stocks_up','stocks_down','relative_strong','relative_weak'):
            rows.extend(scan.get(key) or [])
    else:
        rows=(snapshot.get('markets') or {}).get('equities_and_commodities') or []
    result=defaultdict(list)
    for r in rows:
        if r.get('market')!=m or not r.get('symbol'):
            continue
        if r.get('asset_type') in ('LEVERAGED_ETF','ETF','INVERSE_ETF','FUND','INDEX','PREFERRED','CLOSED_END_FUND'):
            continue
        s=canonical(str(r['symbol']),m)
        if not equity(s,r.get('name') or '',m):
            continue
        reason=None
        if r.get('stale') or r.get('alias_conflict') or r.get('is_latest_eligible') is False:
            reason='ineligible_report_row'
        elif r.get('session_date')!=str(end):
            reason='different_session'
        elif days!=1 and (r.get('actual_baseline_date') or r.get('baseline_date'))!=str(base):
            reason='different_baseline'
        result[s].append((reason,r.get('change_pct' if days==1 else 'return_pct'),r.get('price')))
    return result


def report_link(matches,row):
    if not matches:
        return None
    for reason,change,price in matches:
        if reason:
            return reason
        if price is not None and not math.isclose(float(price),row['price'],rel_tol=.001):
            return 'different_close'
        if change is None or not math.isclose(float(change),row['return_pct'],abs_tol=.05):
            return 'different_or_missing_return'
    return 'aligned'


def describe(rows, groups, waves, m, snapshot, end, base, days, slow, displayed, data):
    market_median=median(x['return_pct'] for x in rows)
    labels={k:sorted(v) for k,v in groups.items()}
    sectors={}
    active={g['name'] for g in waves}
    for name,values in sorted(labels.items()):
        count=len(values)
        sectors[name]=dict(count=count,up=sum(r>0 for r in values),down=sum(r<0 for r in values),
                           median_pct=round(median(values),2) if count>=5 else None,
                           resonance=name in active if count>=5 else None)
    wanted=targets(snapshot,m,end,base,days)
    keep=set(wanted)|{r['symbol'] for r in displayed}
    for item in (snapshot.get('research_focus') or {}).get('items') or []:
        if item.get('market')==m and item.get('symbol'):
            s=canonical(str(item['symbol']),m)
            if equity(s,'',m):
                keep.add(s)
    keep.update(s['symbol'] for s in data.get('signals',[]))
    for group in ('steady','jump','swing'):
        keep.update(r['symbol'] for r in slow[group])
    enriched={}
    for row in rows:
        name=row.get('sector')
        ret=row['return_pct']
        peers=labels.get(name,[])
        peer_med,position=peer_stats(peers,ret)
        comparable=peer_med is not None
        symbol=row['symbol']
        enriched[symbol]=dict(
            name=row['name'][:64],sector=name,sector_source=row.get('sector_source'),
            sector_asof=row.get('sector_asof'),close=row['price'],return_pct=ret,
            market_excess_pp=round(ret-market_median,2),peer_count=len(peers)-1 if peers else None,
            sector_excess_pp=round(ret-peer_med,2) if comparable else None,
            sector_percentile=position,
            resonance=name in active if comparable else None,
            report_match=report_link(wanted.get(symbol),row),
            missing_reason=None if comparable else 'insufficient_peers' if name else 'unclassified')
        clues=[]
        if comparable:
            if position>=80 and ret>0 and peer_med<0:
                clues.append('逆行业走强')
            if position>=80 and ret>0 and name in active:
                clues.append('共振领涨')
            if position<=20 and ret<0 and name in active:
                clues.append('共振掉队')
        if market_median<0 and ret<=0 and ret>market_median and ret>=market_median/2:
            clues.append('弱市抗跌')
        if clues:
            enriched[symbol]['relative_patterns']=clues
    eligible=[s for s,x in enriched.items() if x['sector_excess_pp'] is not None]
    def top(sign):
        return sorted((s for s in eligible if sign*enriched[s]['sector_excess_pp']>0),
                      key=lambda s:(-sign*enriched[s]['sector_excess_pp'],s))[:10]
    leaders,laggards=top(1),top(-1)
    keep.update(leaders+laggards)
    patterns={}
    for tag in ('逆行业走强','共振领涨','共振掉队','弱市抗跌'):
        subset=[s for s,x in enriched.items() if tag in x.get('relative_patterns',[])]
        metric='market_excess_pp' if tag=='弱市抗跌' else 'sector_excess_pp'
        patterns[tag]=sorted(subset,key=lambda s:(-abs(enriched[s][metric]),s))[:5]
        keep.update(patterns[tag])
    absent=dict(return_pct=None,sector_excess_pp=None,sector_percentile=None,
                resonance=None,report_match='unavailable',missing_reason='not_in_aligned_close_pool')
    for symbol in keep:
        if symbol not in enriched:
            enriched[symbol]=dict(absent)
        clue=data.get('classifications',{}).get(symbol)
        if clue:
            enriched[symbol]['business_context']={k:clue[k] for k in (
                'subindustry','subindustry_source','industry_labels','themes','theme_sources',
                'profile_hints','profile_updated','reference_asset','kind') if clue.get(k)}
    return dict(sector_statistics=sectors,sector_resonance=waves,relative_patterns=patterns,
                peer_comparable=len(eligible),peer_leaders=leaders,peer_laggards=laggards,
                by_symbol={s:enriched.get(s,absent) for s in sorted(keep)})

def missing(m,end,base,reason):
    return dict(market=m,session_date=str(end),baseline_date=str(base),quality='missing',
                stale=True,missing_reason=reason,sector_resonance=None,by_symbol=None,slow_trend=None)


def evaluation(root,m,end,cutoff):
    path=root/'data/slow_trend'/f'{m}.evaluation.json'
    try:
        doc=json.loads(path.read_text())
        if (doc.get('version')!=VERSION or doc.get('session_date')!=str(end)
                or datetime.fromisoformat(doc['generated_at'])>cutoff):
            return None
        observations=[]
        for row in doc['research_results']:
            if row['horizon'] not in (5,20,60):
                continue
            result={k:row[k] for k in ('horizon','complete','incomplete','late','pending','mean_return_pct')}
            result['control_method']=row.get('control_method')
            result['groups']={g:{k:stats[k] for k in ('complete','incomplete','non_overlapping',
                'non_overlapping_mean_pct','same_pool_pairs','same_pool_excess_pp','reference_pairs',
                'reference_excess_pp','worst_drawdown_pct','worst_mae_pct','complete_paths','net_scenarios_pct',
                'non_overlapping_net_scenarios_pct','non_overlapping_scheduled','non_overlapping_reference_pairs',
                'non_overlapping_reference_excess_pp','matched_control_pairs','matched_control_excess_pp',
                'matched_members','match_eligible_members','non_overlapping_matched_control_pairs',
                'non_overlapping_matched_control_excess_pp','control_priced','control_gaps','suspect_price_paths',
                'control_suspect_price_paths','gaps') if k in stats}
                for g,stats in row['groups'].items() if g in ('steady','jump','swing','reference','momentum_20s')
                or g in {prefix+t for t in TAGS for prefix in ('tag:','onset:')}}
            observations.append(result)
        return dict(asof=doc['generated_at'],windows=observations)
    except (ValueError,TypeError,OSError,KeyError,AttributeError):
        return None


def market_context(root,snapshot,m,days,now):
    end=endpoint(m,now)
    base=period_base(m,end,days)
    if snapshot.get('session_date',{}).get(m)!=str(end):
        return missing(m,end,base,'parent_session_missing_or_not_latest_complete')
    book,reason=frozen(root,m,end,now)
    if reason:
        return missing(m,end,base,reason)
    slow=public_slow(book)
    capture={}
    inputs=panel_view(root,m,end,load_panel(root,m,end,cutoff=now,frozen_history=book['data']),cutoff=now)
    from modules.ingestion.sector_overlay import add_labels
    for group in ('steady','jump','swing'):
        add_labels(slow[group],inputs[4])
    board=close_board(root,m,end,days,100,inputs,capture=capture)
    meta=board['meta'][m]
    if meta['pending']:
        return dict(missing(m,end,base,'insufficient_aligned_closes'),slow_trend=slow,quality='partial')
    detail=describe(**capture,m=m,snapshot=snapshot,end=end,base=base,days=days,slow=slow,
                    displayed=board['markets'][m],data=book['data'])
    rotation=sector_rotation(m,inputs[0],inputs[4],inputs[2],end,days)
    signals=[]
    for hit in book['data'].get('signals',[]):
        fields=('symbol','name','price','sector','return_20d','return_60d','return_5s',
                'relative_rank_change_pp','volume_ratio','high_gap_pct','residual_z','coverage')
        signals.append(dict({k:hit.get(k) for k in fields},tags=[t for t in hit['tags'] if t in TAGS],**stage_fields(hit)))
    from modules.monitor.risk_details import apply
    apply(root,m,end,book['generated_at'],signals,now)
    add_labels(signals,inputs[4])
    history=book['data'].get('tracking',{})
    previous={}
    for sym,r in history.get('by_symbol',{}).items():
        if r['last_signal_date']>=str(end):
            continue
        previous[sym]={k:r[k] for k in ('last_signal_date','last_tags','signal_sessions','since_last_signal_pct')}
    focus={}
    for item in (snapshot.get('research_focus') or {}).get('items',[]):
        if item.get('market')!=m or not item.get('symbol'):
            continue
        s=canonical(item['symbol'],m)
        info=book['data'].get('follow_results',{}).get(s,{})
        focus[s]=dict(stage_fields(info),coverage=info.get('coverage','missing'),source=info.get('source'),
                      missing_reason=info.get('missing_reason') if info else 'not_tracked_at_freeze')
    themes=book.get('publication',{}).get('themes',[])
    counts=book.get('publication',{}).get('counts',{})
    detail.update(price_basis=meta['price_basis'],adjustment_source=meta.get('adjustment_source'),
                  missing_adjustment=meta['counts'].get('missing_adjustment',0),themes_5s=themes,focus_risks=focus,
                  prior_leaders={k:counts.get(k) for k in ('tracked_count','tracked_missing','tracked_volume','tracked_price_only','tracked_full','cached_reserve')},rotation=rotation,signals=signals,forward_evaluation=evaluation(root,m,end,now),signal_history=dict(
        prior_sessions=history.get('prior_sessions',[]),lookback_sessions=history.get('lookback_sessions',20),
        missing_reason=history.get('missing_reason'),by_symbol=previous))
    issues=[]
    if detail['peer_comparable']<meta['counts']['valid']:
        issues.append('some_industries_missing_or_below_minimum')
    if detail.get('missing_adjustment') or counts.get('adjustment_missing'):
        issues.append('missing_adjustment_evidence')
    if counts.get('tracked_missing'):
        issues.append('prior_leaders_incomplete')
    if any(x['coverage']!='full' for x in focus.values()):
        issues.append('focus_coverage_incomplete')
    partial=bool(issues)
    return dict(market=m,session_date=str(end),baseline_date=str(base),stale=False,
                quality='partial' if partial else 'ok',
                missing_reason=','.join(issues) or None,
                valid=meta['counts']['valid'],classified=meta['sector_coverage'],
                market_median_pct=meta['median_pct'],slow_trend=slow,**detail)


def cross_market(markets):
    # Company description matches are only discovery leads. Each listing keeps its own date.
    matches=defaultdict(lambda:defaultdict(set))
    for m,market in markets.items():
        for s,r in (market.get('by_symbol') or {}).items():
            if (r.get('return_pct') or 0)<=0 or (r.get('sector_excess_pp') or 0)<=0:
                continue
            context=r.get('business_context') or {}
            for tag in (context.get('profile_hints') or []):
                matches[tag][m].add(s)
    return [dict(theme=tag,source='profile_hints',listings={m:dict(session_date=markets[m]['session_date'],
                 symbols=sorted(syms)[:5]) for m,syms in hits.items()})
            for tag,hits in sorted(matches.items()) if len(hits)>1]


def build(root,snapshot,days,*,preview=False):
    cutoff=datetime.fromisoformat(snapshot['generated_at'])
    if cutoff.tzinfo is None:
        raise ValueError('expected aware snapshot cutoff')
    markets={}
    for m in VENUES:
        try:
            data=market_context(root,snapshot,m,days,cutoff)
            encode(data)
            markets[m]=data
        except Exception as exc:
            LOG.warning('Equity context %s not available (%s)',m,type(exc).__name__)
            end=endpoint(m,cutoff)
            markets[m]=missing(m,end,period_base(m,end,days),'invalid_or_unavailable_inputs')
    states={r['quality'] for r in markets.values()}
    quality=next(iter(states)) if len(states)==1 else 'partial'
    return dict(schema_version='1.3',cross_market_clues=cross_market(markets),snapshot_id='equity-'+snapshot['snapshot_id'],
                parent_snapshot_id=None if preview else snapshot['snapshot_id'],
                generated_at=snapshot['generated_at'],archive_date=snapshot['archive_date'],
                run_kind='standalone_preview' if preview else snapshot.get('run_kind','scheduled'),
                period=PERIODS[days],window_days=days,
                window='previous_trading_close' if days==1 else 'calendar_days_to_previous_open_session',
                quality=quality,stale=any(v['stale'] for v in markets.values()),markets=markets,
                methodology=dict(scope='Trend close equity candidates, not full market. All signed returns before display limits.',
                    source='Trade_db dated ledger and versioned Tencent daily close panel; CN local industries, HK/US iShares holdings, mapped Eastmoney and Yahoo equity sectors. US missing historical closes only: Tencent or Yahoo daily USD, same ticker and at least 3 matching closes including latest at ingestion. A/H cash turnover from the existing panel, BaoStock, HKEX and unadjusted Eastmoney daily bars.',
                    price_basis='qfq where explicitly marked: session-anchored forward adjustment. No dividend reinvestment. Provider daily screen moves are separate.',
                    sector_resonance='n>=5, up>n/2 and median return > max(0,market median). UI shows first 3.',
                    peer_includes_self=False,sector_excess_pp='stock return minus median of at least five other stocks in its sector, percentage points',
                    sector_percentile='midrank among other peers 0..100, including flat and negative returns',
                    slow_trend='Latest frozen UI groups, max 10 each. 39+20 disjoint trading sessions for strength. 20/60 calendar days for displayed returns regardless of report period. MA and drawdown use trading sessions. reported_20=20 session median cash amount. reported_40=ratio of two complete 20-session medians. price_volume_proxy=close times share volume throughout that comparison.',
                    us_turnover='USD vendor notional, not audited consolidated turnover. Tencent regular closes first, Sina only on missing historical sessions with independently checked volume and prices. Slow 40-session observations may combine vendors. Never infer cash flow from traded value.',
                    rotation='Adjacent windows, same members frozen at cutoff. Require >=5 peers, >=60% overlap. Partial coverage is not full-market breadth.',
                    relative_patterns='Up and peer P80+ against falling or resonating sector. Down and P20- in resonating sector. Defensive if loss no more than half a falling pool median. Up to five per pattern.',
                    forward_evaluation='5/20/60 trading sessions from next close. Gross returns at exit-date qfq vintage. Reference=slow-6 scoring on the adjusted pool. momentum_20s=qfq 20-session leaders. onset=verified new tag absent in previous five observed sessions. Same pool=all new eligible. Net scenarios deduct 0/20/50 bps. Null if unobserved. Overlapping cohorts unless specified. Matched spread uses only complete same-sector control pairs fixed at signal time (cap within 2x, same-day cash within 3x), gross percentage points. Non-overlapping windows scheduled before observing exits.',
                    evidence='Supplementary iShares classifications use holdings dates. Mapped vendor industries use the matched quote session, not issuer release dates. Missing or ambiguous labels stay null. Supplemental labels never rescore an existing frozen ranking. Amount sources count both endpoints of each pair.',
                    breadth='amount_share_pct compares end sessions only across classified names with both reported amounts. Not full-window turnover. high20_breakouts uses 21 complete closes. Missing coverage is null.',
                    signals='Independent slow universe. 5s=5 completed sessions; volume_ratio=median share volume last 5 / prior 20 sessions; rank change vs previous 5 sessions. Breakout and pullback are research leads.',
                    residual_z='54 previous log returns: OLS on market and industry medians excluding self. Last 5 residuals / (sqrt(5)*daily residual sigma). No causal inference. Null if insufficient or collinear.',
                    signal_history='Past observed tags within last 20 completed sessions for still-covered names. Price change since latest signal close, no claim of tradable performance. No prior observations means unknown. Price-only alerts outside ranks require 25 verified closes. Unobserved turnover and peer tests stay null.',
                    business_context='Dated labels and public filings. Profile hints are keyword matches from historical descriptions, not verified sectors or current catalysts.',
                    path='Jump if ex_best_pct (20 calendar day compounded return without largest daily gain) < half full return, swing takes priority. positive_weeks counts 4 disjoint five-session blocks.',
                    industry_percentile='slow-8 compares first 39 and last 20 disjoint session returns against >=5 other peers. Displayed 20d/60d are calendar returns.',
                    stages='Fixed latest session regardless of report period. peer_wins_4w counts 4 disjoint 5-session blocks above other peers. defense_pp is average excess on >=4 falling market-median sessions out of 20. Unknown = no consecutive comparison.',
                    themes_5s='Same pool and sectors, recent vs preceding five sessions. Breadth rises by >=20pp into resonance for expansion. Weakness after resonance with breadth down >=20pp or negative excess = fading.',
                    long_context='Separately verified adjusted 120/250 trading sessions, background only. Not used for ranking.',
                    cross_market_clues='Positive return and positive sector excess among disclosed names in at least two markets sharing a profile hint. May include multiple listings of one issuer. Not confirmation or fund flows.',
                    by_symbol='UI rising top 100, matched report & focus symbols, displayed slow groups and signed peer extremes. Null does not imply zero.',
                    join='market + canonical listed symbol + session. Only report_match=aligned may describe the parent return. Other rows are independent close comparisons.',
                    peer_extremes='sorted by excess, not absolute direction or causal alpha'),
                research_instructions=GUIDE)


def compact(market):
    if not market['by_symbol']:
        return {k:market[k] for k in ('session_date','quality','missing_reason')}
    slow=market['slow_trend']
    summary={k:market[k] for k in ('session_date','baseline_date','valid','classified','peer_comparable')}
    summary['sector_resonance']=market['sector_resonance'][:3]
    summary['slow_trend']={g:[r['symbol'] for r in slow[g][:3]] for g in ('steady','jump','swing') if g in slow}
    if 'rotation' in market:
        summary['rotation']=[dict(name=r['name'],state=r['state']) for r in market['rotation']['groups']
                             if r['state'] not in ('样本不足','未共振')][:3]
        summary['changes']=[dict(symbol=x['symbol'],tags=x['new_tags']) for x in market.get('signals',[]) if x.get('new_tags')][:3]
        summary['signal_counts']={tag:sum(tag in r['tags'] for r in market.get('signals',[])) for tag in TAGS}
        if market.get('signals_total') is not None:
            summary['signal_counts_scope']='truncated_sample'
    summary['peer_leaders']={s:market['by_symbol'][s]['sector_excess_pp'] for s in market['peer_leaders'][:3]}
    summary['peer_laggards']={s:market['by_symbol'][s]['sector_excess_pp'] for s in market['peer_laggards'][:3]}
    return summary


def _reference(detail,days):
    raw=encode(detail)
    link=dict(period=detail['period'],quality=detail['quality'],stale=detail['stale'],
              branch='agent-data',path=relative_path(days,detail['archive_date']),
              sha256=hashlib.sha256(raw).hexdigest())
    return raw,link


def bound_detail(detail):
    # Trim only optional enrichments in deterministic order. Never truncate parent-linked ranks.
    omitted=list(detail.get('omitted_for_size',[]))
    for opt in ('history_outside_report','extra_profiles','thin_rotation','signal_background','history','business_context','extended_stats','secondary_signals'):
        if len(encode(detail))<=MAX_DETAIL:
            return
        for v in detail['markets'].values():
            by=v.get('by_symbol') or {}
            history=v.get('signal_history',{})
            if opt=='history_outside_report' and history:
                history['by_symbol']={k:r for k,r in history['by_symbol'].items() if k in by}
            if opt=='extra_profiles':
                for row in by.values():
                    ctx=row.get('business_context',{})
                    for k in ('theme_sources','industry_labels'):
                        if not ctx.get('reference_asset'):
                            ctx.pop(k,None)
            if opt=='thin_rotation' and v.get('rotation'):
                rot=v['rotation']
                rot['groups']=[r for r in rot['groups'] if r['quality']=='ok']
            if opt=='signal_background':
                for hit in v.get('signals',[]):
                    hit.pop('long_context',None)
            if opt=='extended_stats':
                for window in (v.get('forward_evaluation') or {}).get('windows',[]):
                    window['groups']={k:r for k,r in window['groups'].items() if not k.startswith(('tag:','onset:'))}
            if opt=='secondary_signals':
                v.setdefault('signals_total',len(v.get('signals',[])))
                v['signals']=v.get('signals',[])[:30]
            if opt=='history':
                v.pop('signal_history',None)
            if opt=='business_context':
                for row in by.values():
                    row.pop('business_context',None)
        if opt not in omitted:
            omitted.append(opt)
        detail['omitted_for_size']=omitted
    if len(encode(detail))>MAX_DETAIL:
        raise ValueError('equity context exceeds bounded size')


def _extension_link(block):
    header={k:block[k] for k in ('schema_version','snapshot_id','generated_at','quality','stale') if k in block}
    return dict(header,detail_in='equity_context.market_extensions')


def _layouts(snapshot,days):
    """Lossless alternatives in priority order. Each uses the same frozen detail path."""
    yield snapshot,{}
    samples={}
    if days!=1:
        health=[]
        for h in snapshot.get('source_health',[]):
            rows=h.get('excluded_candidates') or []
            if len(rows)>3:
                domain=h['domain']
                if domain in samples:
                    raise ValueError('duplicate excluded sample domain')
                samples[domain]=rows
                h=dict(h,excluded_candidates=rows[:3],excluded_sample_size=len(rows),
                       full_sample_in='equity_context.excluded_samples.'+domain)
            health.append(h)
        if samples:
            yield dict(snapshot,source_health=health),dict(excluded_samples=samples)
    block=snapshot.get('market_extensions') or {}
    if block.get('schema_version'):
        parent=dict(snapshot,market_extensions=_extension_link(block))
        if samples:
            yield dict(parent,source_health=health),dict(excluded_samples=samples,market_extensions=block)
        # The extension alone may fit in the detail even when both blocks do not.
        yield parent,dict(market_extensions=block)


def pack(root,output,snapshot,days,limit):
    """Write a linked public supplement before the parent is frozen."""
    from generate_agent_snapshot import atomically_write
    original=encode(snapshot)
    # Old standalone exporters may not have a parent id or cutoff. Never guess one.
    if not all(k in snapshot for k in ('archive_date','snapshot_id','session_date','generated_at')):
        return original
    if (output/FOLDERS[days]/(snapshot['archive_date']+'.json')).exists():
        raise ValueError('refusing to replace frozen equity context')
    detail=build(root,snapshot,days)
    event_raw=None
    if (root/'data/daily_catalysts').is_dir():
        import agent_stock_events as leads
        event_raw=leads.encode(leads.build(root,snapshot,days))
        detail['stock_events']=leads.reference(days,snapshot['archive_date'],event_raw)
        leads.validate(snapshot,days,detail['stock_events'],event_raw)
    bound_detail(detail)
    summary={m:compact(v) for m,v in detail['markets'].items()}
    rich=dict(markets=summary,research_instructions=GUIDE,
              peer_leader_unit='sector_excess_pp',slow_window='39+20 disjoint sessions; 20/60 calendar returns shown')
    # Leave room for variation in weekly/monthly diagnostics. The 90% target
    # must never discard samples or force an otherwise valid archive to fail.
    target=limit*9//10
    best=None
    for parent,extras in _layouts(snapshot,days):
        layout=rich
        raw,ref=_reference(dict(detail,**extras),days)
        if len(raw)>MAX_DETAIL:
            # A mandatory linked extension may fit once optional context is trimmed.
            from copy import deepcopy
            reduced=deepcopy(dict(detail,**extras))
            try:
                bound_detail(reduced)
            except ValueError:
                continue
            raw,ref=_reference(reduced,days)
            layout=dict(rich,markets={m:compact(v) for m,v in reduced['markets'].items()})
        for priority,fields in enumerate((layout,dict(research_instructions=GUIDE),{})):
            data=encode(dict(parent,equity_context=dict(ref,**fields)))
            if len(data)<=limit:
                score=(priority,len(data))
                if best is None or score<best[0]:
                    best=score,data,raw,ref
                break
        if best and (days==1 or best[0]<=(0,target)):
            break
    if best is None:
        raise ValueError('snapshot exceeds byte budget after splitting public supplements')
    _,data,raw,ref=best
    validate_link(json.loads(data),days,raw)
    # Precondition: generate() checked that the parent archive does not exist.
    # The publisher holds the writer lock. Retry can replace an unpublished orphan only.
    if event_raw is not None:
        atomically_write(output/detail['stock_events']['path'].removeprefix('agent/v1/'),event_raw)
    atomically_write(output/ref['path'].removeprefix('agent/v1/'),raw)
    return data


def validate_link(snapshot,days,raw):
    ref=snapshot['equity_context']
    detail=json.loads(raw)
    if (snapshot.get('period','daily')!=PERIODS[days] or ref.get('period')!=PERIODS[days]
            or ref.get('quality')!=detail.get('quality') or ref.get('stale')!=detail.get('stale')
            or ref.get('branch')!='agent-data' or ref.get('path')!=relative_path(days,snapshot['archive_date'])
            or hashlib.sha256(raw).hexdigest()!=ref.get('sha256')
            or detail.get('archive_date')!=snapshot['archive_date']
            or detail.get('parent_snapshot_id')!=snapshot['snapshot_id']
            or detail.get('generated_at')!=snapshot['generated_at']
            or detail.get('period')!=PERIODS[days] or detail.get('window_days')!=days
            or set(detail.get('markets',{}))!=set(VENUES)):
        raise ValueError('equity context archive link mismatch')
    block=snapshot.get('market_extensions') or {}
    if block.get('detail_in') or 'market_extensions' in detail:
        stored=detail.get('market_extensions')
        if not stored or not stored.get('schema_version') or stored.get('detail_in') or block!=_extension_link(stored):
            raise ValueError('market extensions archive mismatch')
    samples=detail.get('excluded_samples',{})
    seen=set()
    for health in snapshot.get('source_health',[]):
        if health.get('full_sample_in'):
            domain=health['domain']
            sample=samples.get(domain,[])
            if (domain in seen or health['full_sample_in']!='equity_context.excluded_samples.'+domain
                    or len(sample)<=3 or len(sample)!=health.get('excluded_sample_size')
                    or sample[:3]!=health.get('excluded_candidates')):
                raise ValueError('excluded sample archive mismatch')
            seen.add(domain)
    if seen!=set(samples):
        raise ValueError('unreferenced excluded samples')
    for m,v in detail['markets'].items():
        if v['quality']!='missing' and v['session_date']!=snapshot['session_date'].get(m):
            raise ValueError('equity context market date mismatch')
    if 'markets' in ref and ref['markets']!={m:compact(v) for m,v in detail['markets'].items()}:
        raise ValueError('equity context summary mismatch')


def event_path(snapshot,days,detail,read):
    if 'stock_events' not in detail:
        return set()
    import agent_stock_events as leads
    path=leads.relative_path(days,snapshot['archive_date'])
    # Never dereference an untrusted path from a supplement.
    raw=read(path)
    leads.validate(snapshot,days,detail['stock_events'],raw)
    return {path}


def linked_paths(output,snapshot,days):
    ref=snapshot.get('equity_context') or {}
    if not ref.get('path'):
        return set()
    expected=relative_path(days,snapshot['archive_date'])
    raw=(output/expected.removeprefix('agent/v1/')).read_bytes()
    validate_link(snapshot,days,raw)
    return {expected} | event_path(snapshot,days,json.loads(raw),
                                   lambda path:(output/path.removeprefix('agent/v1/')).read_bytes())


def previews(root,output,now):
    """Separate namespace, no simulated main snapshot or access to user data."""
    from generate_agent_snapshot import immutably_create
    now=now.astimezone(BJT)
    paths=[]
    for days,period in PERIODS.items():
        day=str(now.date())
        path=output/'equity_context/preview'/day/(period+'.json')
        if not path.exists():
            parent=dict(archive_date=day,generated_at=now.isoformat(timespec='seconds'),
                        snapshot_id=f'preview-{period}-{day}-{int(now.timestamp())}',
                        session_date={m:str(endpoint(m,now)) for m in VENUES})
            payload=build(root,parent,days,preview=True)
            bound_detail(payload)
            raw=encode(payload)
            if payload['stale'] or len(raw)>MAX_DETAIL:
                raise ValueError('preview incomplete')
            immutably_create(path,raw)
        paths.append(path)
    return paths
