"""Frozen, versioned close-to-close research. Only refresh_metrics can fetch quotes."""
import gzip
import hashlib
import json
import logging
import math
import os
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta
from statistics import fmean
from zoneinfo import ZoneInfo

from modules.monitor.trend_stages import STAGE_FIELDS
from modules.ingestion.tencent_quote import fetch_quotes
from modules.market_sessions import HK_HALF_DAYS, us_close_at
from modules.monitor.slow_trend import BJT, VERSION, endpoint, trading

LOG = logging.getLogger(__name__)
HORIZONS = (5, 20, 60)
COST_BPS = (0, 20, 50)
MAX_EXTRA = 300  # Tencent fetch_quotes batches 100 names, up to three simultaneous requests.
SCHEMA = 7
CONTROL_GROUPS = ('steady', 'jump', 'swing')
CONTROL_METHOD = 'same_sector_cap2_amount3_v1'
SUSPECT = 'path:possible_corporate_action_or_bad_quote'


def _first_write(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.exists():
        return
    tmp = path.with_suffix(f'.{os.getpid()}.tmp')
    try:
        with gzip.open(tmp, 'wt', encoding='utf8') as f:
            json.dump(payload, f, allow_nan=False, ensure_ascii=False, separators=(',', ':'))
        os.link(tmp, path)
    except FileExistsError:
        pass
    finally:
        tmp.unlink(missing_ok=True)


def _pick(row, fields):
    return {k: row[k] for k in fields if k in row}


_HISTORY_FIELDS = ('price_basis','adjustment_source','market', 'session_date', 'counts', 'rows', 'sector_map', 'volume_schema', 'methods_revision')
_BOARD_FIELDS = """
symbol raw_symbol name sector sector_source sector_asof price price_date market_cap amount tier
return_20d return_60d return_pct baseline_dates liquidity volume_ratio liquidity_basis turnover_ratio_basis
ma_gap_pct high_gap_pct above persistence drawdown risk jump_days best_day_pct ex_best_pct positive_weeks
above_days spark return_5s previous_5s prior_40s breakout turnover_5v20 residual_z tags market_percentile
peer_count industry_percentile liquidity_percentile base_score flags risk_percentile profile
inst_factor inst_label inst_change_pp inst_delta_abs inst_delta_pct inst_start_value inst_end_value
inst_start_date inst_end_date inst_metric_unit inst_date inst_source inst_text inst_direction
price_basis capital_signal_score inst_used trend_score catalyst_tags score_rank legacy_rank
""".split()
_PROOF_FIELDS = ('asof','key','delta','source')
_SIGNAL_FIELDS = ('symbol','name','price','sector','return_20d','return_60d','return_5s',
                  'relative_rank_change_pp','volume_ratio','high_gap_pct','residual_z','tags','coverage')


def _display_row(row):
    """Copy public display fields only, never an upstream provider payload."""
    out = _pick(row, [*_BOARD_FIELDS,*STAGE_FIELDS])
    out['capital_signal_items'] = [_pick(item, ('key','label','value','direction','score','source','asof',
        'tooltip','start_value','end_value','delta_abs','delta_pct','start_date','end_date','unit'))
        for item in row.get('capital_signal_items', [])]
    if row.get('capital_signal_coverage'):
        out['capital_signal_coverage'] = _pick(row['capital_signal_coverage'],
            ('status','text','reason','hit','missing','item_count','latest_asof'))
    # Components and the dated proof already live in the frozen candidates.
    return out


def _digest(book):
    body = {k:v for k,v in book.items() if k!='publication_sha256'}
    return hashlib.sha256(json.dumps(body,sort_keys=True,ensure_ascii=False,allow_nan=False,
                                     separators=(',',':')).encode()).hexdigest()


def check_display(book,board):
    data=book['data']
    if (board['version'],board['market'],board['session_date'],board['generated_at']) != (
            book['version'],data['market'],data['session_date'],book['generated_at']):
        raise ValueError('frozen board identity mismatch')
    for key,profile in (('items','steady'),('jump','jump'),('swing','swing')):
        picks=[r for r in book['candidates'] if r['profile']==profile][:10]
        actual=board.get(key,[])
        if [(r['symbol'],r['trend_score']) for r in actual]!=[(r['symbol'],r['trend_score']) for r in picks]:
            raise ValueError('frozen board ranking mismatch')


def freeze(folder, data, board, candidates, *, publish=False):
    """Only market data and strategy outputs. Never replace the first publication."""
    path = folder/'research'/data['market']/f"{data['session_date']}.{VERSION}.json.gz"
    if path.is_file():
        return
    clean = _pick(data, ('price_basis','adjustment_source','market', 'session_date', 'counts', 'sector_map', 'classifications',
                         'legacy', 'legacy_groups', 'signals', 'tracking', 'methods_revision', 'volume_schema',
                         'control_universe','simple_20s','v6_groups','observed','states','follow_results','public_follow'))
    clean['rows'] = [_pick(r, ('symbol', 'name', 'sector', 'sector_source', 'sector_asof',
                               'cap', 'amount', 'amount_timestamp','hkex_checked_at', 'prices', 'volume', 'cash_observed',
                               'cash_provider', 'cash_checked_at','qfq','factor_checked_at','volume_break')) for r in data['rows']]
    fields = ('symbol', 'trend_score', 'score_rank', 'profile', 'components', 'flags',
              'institution_evidence', 'legacy_rank')
    book = dict(version=VERSION, generated_at=board['generated_at'], data=clean,
                candidates=[_pick(r, fields) for r in candidates])
    if publish:
        check_display(book,board)
        clean['signals'] = [_pick(row,_SIGNAL_FIELDS+STAGE_FIELDS) for row in data['signals']]
        clean['counts'] = {k:v for k,v in data['counts'].items() if type(v) is int}
        for item in book['candidates']:
            if item.get('institution_evidence'):
                item['institution_evidence'] = _pick(item['institution_evidence'],_PROOF_FIELDS)
            if item.get('components'):
                item['components'] = _pick(item['components'],('strength','persistence','liquidity','stability'))
        book['publication'] = {key:[_display_row(row) for row in board[key]]
                               for key in ('items','jump','swing')}
        book['publication']['themes'] = board.get('themes',[])
        book['publication'].update(_pick(board,('price_basis','adjustment_source')))
        book['publication']['counts'] = {k:v for k,v in board['counts'].items() if type(v) is int}
    # Commit matches with the signal. Never reconstruct controls for a historic frozen book.
    # Current ranking code supplies the exact post-feature pool. A present
    # empty pool means no matches, never fall back to unfiltered input rows.
    control_rows = clean['rows']
    if 'control_universe' in clean:
        eligible = set(clean['control_universe'] or ())
        control_rows = [row for row in control_rows if row['symbol'] in eligible]
    clean['controls'] = _match_controls(control_rows, _groups(book))
    clean['control_method'] = CONTROL_METHOD
    if publish:
        book['publication_sha256'] = _digest(book)
    _first_write(path, book)


def frozen_session(folder,market,end,version=VERSION):
    path=folder/'research'/market/f'{end}.{version}.json.gz'
    if not path.exists():
        return None
    book=_read(path)
    data=book['data']
    if (book['version'],data['market'],data['session_date'])!=(version,market,str(end)):
        raise ValueError('foreign frozen session')
    return book


def publication(book):
    """Replay the first successful freeze. Old files cannot supply a replacement board."""
    if 'publication' not in book:
        return None
    data=book['data']
    board=dict(book['publication'],version=book['version'],market=data['market'],
               session_date=data['session_date'],generated_at=book['generated_at'],signals=data['signals'])
    check_display(book,board)
    picks={r['symbol']:r for r in book['candidates']}
    for key in ('items','jump','swing'):
        board[key]=[dict(r,**_pick(picks[r['symbol']],('institution_evidence','components'))) for r in board[key]]
    return board,_pick(data,_HISTORY_FIELDS)


def next_session(m, d):
    d += timedelta(days=1)
    while not trading(m, d):
        d += timedelta(days=1)
    return d


def _groups(snapshot):
    data = snapshot.get('data', {})
    candidates = snapshot['candidates']
    pool = [r['symbol'] for r in candidates]
    groups = {k: [r['symbol'] for r in candidates if r['profile'] == k][:10]
              for k in ('steady', 'jump', 'swing')}
    # No fallback for a genuinely empty legacy list. Old fixtures without a
    # shadow run retain the old comparison against the ungrouped score.
    legacy = data.get('legacy', pool)
    groups.update(ranked=pool[:10], legacy=legacy[:10], same_pool=pool, legacy_pool=legacy)
    for key, symbols in data.get('legacy_groups', {}).items():
        groups['legacy_' + key] = symbols[:10]
    groups['reference'] = groups.get('legacy_steady', groups['legacy'])
    if 'v6_groups' in data:
        for key,symbols in data['v6_groups'].items():
            groups['v6_'+key]=symbols[:10]
        groups['reference']=groups['v6_steady']
    if data.get('simple_20s'):
        groups['momentum_20s']=data['simple_20s']
    for r in data.get('signals', []):
        for tag in r['tags']:
            groups.setdefault('tag:' + tag, []).append(r['symbol'])
            if (r.get('symbol') in data.get('observed',[]) and tag in r.get('new_tags',[]) and r['symbol'] in data.get('tracking',{}).get('complete_5s',[])
                    and tag not in data.get('tracking',{}).get('cooldown',{}).get(r['symbol'],[])):
                groups.setdefault('onset:'+tag,[]).append(r['symbol'])
    return {k: list(dict.fromkeys(v)) for k, v in groups.items()}


def _positive(x):
    return isinstance(x, (float, int)) and not isinstance(x, bool) and math.isfinite(x) and x > 0


def _match_controls(rows, groups):
    """One control per signal within each group, never selected on later price availability.

    The eligible controls are other analysed securities on this market/session,
    excluding every new/old slow pick and every scan hit. Require the same
    sector, a 2x cap band and a 3x session cash turnover band. Resolve scarce
    choices first, then shortest log-distance and ticker. Keep partial *initial*
    matching visible. Subsequent gaps never cause reweighting or replacement.
    """
    excluded = set(groups['same_pool'] + groups['legacy_pool'])
    for group, members in groups.items():
        if group.startswith(('tag:','v6_','onset:')):
            excluded.update(members)
    features = {}
    controls = defaultdict(list)
    for row in rows:
        symbol = row['symbol']
        sector, cap, amount = row.get('sector'), row.get('cap'), row.get('amount')
        if (not sector or not _positive(cap) or not _positive(amount)
                or not row.get('prices') or not _positive(row['prices'][-1])
                or not row.get('volume') or not _positive(row['volume'][-1])):
            continue
        features[symbol] = (sector, math.log(cap), math.log(amount))
        if symbol not in excluded:
            controls[sector].append(symbol)
    choices = {}
    for s in excluded & features.keys():
        sector, size, cash = features[s]
        options = []
        for target in controls[sector]:
            _, size2, cash2 = features[target]
            x, y = abs(size-size2), abs(cash-cash2)
            if x <= math.log(2)+1e-12 and y <= math.log(3)+1e-12:
                options.append((x+y, target))
        choices[s] = sorted(options)
    output = {}
    for key, members in groups.items():
        if key not in CONTROL_GROUPS and not key.startswith(('tag:','onset:')):
            continue
        chosen = output[key] = {}
        used = set()
        for s in sorted(members, key=lambda s: (len(choices.get(s, ())), s)):
            for _, target in choices.get(s, ()):
                if target not in used:
                    chosen[s] = target
                    used.add(target)
                    break
    return output


def _suspect_paths(symbols, daily):
    """Quarantine abrupt unadjusted price ratios. This is not a split/dividend adjustment.

    Compare consecutive available observations during the holding period.
    Missing intermediate dates still preclude path risk, as in the original book.
    """
    flagged = set()
    for symbol in symbols:
        previous = daily[0]['prices'][symbol]
        for item in daily[1:]:
            value = item['prices'].get(symbol) if item else None
            if value is None:
                continue
            if not _positive(value) or not .55 < value/previous < 1.8:
                flagged.add(symbol)
                break
            previous = value
    return flagged


def compare(snapshot, entry, exit_prices):
    """Strict, paired comparison for the dashboard. No substitution on missing prices."""
    g = _groups(snapshot)
    members = set(g['same_pool'] + g['reference'])
    available = {s for s in members if _positive(entry.get(s)) and _positive(exit_prices.get(s))}
    available -= _suspect_paths(available, [{'prices':entry}, {'prices':exit_prices}])
    result = dict(valid=False, expected=len(members), available=len(available))
    if g['steady'] and g['reference'] and set(g['steady'] + g['reference']) <= available:
        result['valid'] = True
        for key in ('steady', 'reference', 'same_pool'):
            result[key] = (fmean(100*(exit_prices[s]/entry[s]-1) for s in g[key])
                           if set(g[key]) <= available else None)
    return result


def _close(m, d):
    if m == 'US':
        return us_close_at(d)
    if m == 'HK':
        return datetime.combine(d, time(12 if d in HK_HALF_DAYS else 16, 10), ZoneInfo('Asia/Hong_Kong'))
    return datetime.combine(d, time(15), BJT)


def _quote_reason(q, s, m, d, now):
    if not q:
        return 'quote_missing'
    if q.get('symbol') != s or q.get('session_scope') != 'regular':
        return 'identity_or_session_mismatch'
    boundary = _close(m, d)
    try:
        ts = datetime.fromisoformat(q['timestamp'])
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=ZoneInfo(q['timestamp_timezone']))
        ts = ts.astimezone(boundary.tzinfo)
    except (KeyError, TypeError, ValueError):
        return 'timestamp_invalid'
    if ts.date() != d or ts < boundary or ts > now:
        return 'not_session_close'
    if q.get('suspended') is True or q.get('trade_status') == 'suspended':
        return 'suspended'
    if not _positive(q.get('volume')):
        # The Tencent adapter does not establish why a security did not trade.
        return 'zero_volume' if q.get('volume') == 0 else 'volume_missing'
    if not _positive(q.get('price')) or q.get('adjustment') != 'unadjusted':
        return 'price_unverified'
    return None


def _compact(book):
    """Cache only the frozen memberships and today's closes, not 60 bars per name."""
    data = book['data']
    closes, gaps = {}, {}
    for row in data['rows']:
        s = row['symbol']
        if not row.get('prices') or not _positive(row['prices'][-1]):
            gaps[s] = 'price_unverified'
        elif 'volume' in row and (not row['volume'] or not _positive(row['volume'][-1])):
            gaps[s] = 'zero_volume' if row['volume'] and row['volume'][-1] == 0 else 'volume_missing'
        else:
            closes[s] = row['prices'][-1]
    for hit in data.get('signals',[]):
        if hit.get('coverage') in ('price_volume_only','price_only') and _positive(hit.get('price')):
            closes.setdefault(hit['symbol'],hit['price'])
    record = dict(version=book['version'], generated_at=book['generated_at'], market=data['market'],
                  session_date=data['session_date'], groups=_groups(book), prices=closes, gaps=gaps)
    record.update(_pick(data, ('price_basis','methods_revision', 'controls', 'control_method')))
    return record


def _read(path):
    with gzip.open(path, 'rt', encoding='utf8') as stream:
        book=json.load(stream)
    if 'publication' in book or 'publication_sha256' in book:
        if 'publication' not in book or book.get('publication_sha256')!=_digest(book):
            raise ValueError('frozen publication checksum mismatch')
    return book


def _panel(folder, market, end=None):
    base = folder/'research'/market
    panel = {}
    for path in sorted(base.glob(f'*.{VERSION}.json.gz')):
        d = date.fromisoformat(path.name[:10])
        if (end and d > end) or not trading(market, d):
            continue
        obs = base/'outcomes'/path.name
        record = _read(obs) if obs.exists() else _compact(_read(path))
        if (record['version'], record['market'], record['session_date']) != (VERSION, market, str(d)):
            raise ValueError('foreign observation in forward book')
        if record.get('price_basis')=='qfq':
            cutoff=datetime.fromisoformat(record['generated_at'])
            # Only the exit cohort needs these factors, and only at evaluation.
            record['factor_vintage']=(folder.parent.parent,market,d,cutoff)
        panel[d] = record
    return panel


def _calendar(panel, market):
    if not panel:
        return []
    days, last = [min(panel)], max(panel)
    while days[-1] < last:
        days.append(next_session(market, days[-1]))
    return days


def _on_time(record, m, day, entry):
    # The publication must predate the possible entry, not just the evaluation.
    ts = datetime.fromisoformat(record['generated_at'])
    return ts.tzinfo is not None and _close(m, day) <= ts < _close(m, entry)


_TRANSIENT = frozenset({'quote_missing', 'not_session_close', 'timestamp_invalid',
                        'volume_missing', 'price_unverified'})


def _due(m, end, now, tracking):
    """The existing timer can make up to three passes in the same exchange close window."""
    boundary = _close(m, end)
    if (now.tzinfo is None or now.astimezone(boundary.tzinfo).date() != end
            or not boundary <= now <= boundary + timedelta(hours=5) or not trading(m, end)):
        return False
    if tracking is None:
        return True
    try:
        # Outcomes written before retry support represent one completed pass.
        checked = datetime.fromisoformat(tracking['checked_at'])
        attempts = tracking.get('attempts', 1)
        return (checked.tzinfo is not None and boundary <= checked <= now - timedelta(minutes=15)
                and type(attempts) is int and 1 <= attempts < 3
                and any(tracking['gaps'].get(k, 0) > 0 for k in _TRANSIENT))
    except (AttributeError, KeyError, TypeError, ValueError):
        return False


def _track(folder, m, end, panel, days, now):
    """Only the scheduled updater calls this. Never revisit an older session."""
    target = folder/'research'/m/'outcomes'/f'{end}.{VERSION}.json.gz'
    if end not in panel:
        return
    today = panel[end]
    prior = today.get('tracking')
    if (not _due(m, end, now, prior) or endpoint(m, now) != end
            or target.exists() != (prior is not None)):
        return
    published = datetime.fromisoformat(today['generated_at'])
    if published.tzinfo is None or not _close(m, end) <= published <= now:
        return
    priority = {}
    for age, d in enumerate(reversed(days[:-1][-max(HORIZONS)-1:]), 1):
        old = panel.get(d)
        if not old or not _on_time(old, m, d, days[-age]):
            continue
        # First entry/exit, then intermediate MAE observations. Within each tier
        # prioritize displayed portfolios and tags over benchmark-only members.
        due = age == 1 or age-1 in HORIZONS
        for group, members in old['groups'].items():
            order = (not due, int(group in ('same_pool', 'legacy_pool')))
            for s in members:
                priority[s] = min(priority.get(s, order), order)
        for pairs in old.get('controls', {}).values():
            order = (not due, 2)
            for s in pairs.values():
                priority[s] = min(priority.get(s, order), order)
    missing = priority.keys() - today['prices'].keys()
    # The original budget and exclusions (notably suspensions and request_cap)
    # remain fixed, even if successful names freed up slots on a second pass.
    eligible = missing if prior is None else {s for s in missing if today['gaps'].get(s) in _TRANSIENT}
    ordered = sorted(eligible, key=lambda s: (priority[s], s))
    requested = ordered[:MAX_EXTRA]
    if prior is not None and not requested:
        return
    for s in ordered[MAX_EXTRA:]:
        today['gaps'][s] = 'request_cap'
    found = {}
    if requested:
        try:
            found = fetch_quotes(requested, m, timeout=2)
        except Exception:
            LOG.warning('Forward quote batch unavailable for %s', m, exc_info=True)
    timestamps = dict((prior or {}).get('extra_timestamps', {}))
    official={}
    if m=='HK' and found:
        from modules.analysis.daily_peers import hkex_evidence
        boundary=_close(m,end)-timedelta(minutes=10,seconds=1)
        prices={s:q['price'] for s,q in found.items() if q.get('timestamp')==str(boundary.replace(tzinfo=None))
                and q.get('symbol')==s and q.get('provider')=='Tencent' and q.get('price')}
        if prices:
            official=hkex_evidence(folder.parent.parent,end,prices,now,allow_fetch=False)
    for s in requested:
        q = found.get(s)
        reason = _quote_reason(q, s, m, end, now)
        if reason=='not_session_close' and s in official and q.get('adjustment')=='unadjusted' and _positive(q.get('volume')):
            reason=None
            today.setdefault('hkex_verified',{})[s]=official[s][3]
        if reason:
            today['gaps'][s] = reason
        else:
            today['prices'][s] = q['price']
            today['gaps'].pop(s, None)
            timestamps[s] = q['timestamp']
    today['tracking'] = dict(checked_at=now.isoformat(), source='Tencent', extra_timestamps=timestamps,
                             attempts=1 if prior is None else prior.get('attempts', 1) + 1,
                             pending=len(priority), requested=(prior or {}).get('requested', len(requested)),
                             last_requested=len(requested), recovered=len(timestamps),
                             gaps=dict(Counter(today['gaps'].get(s, 'not_tracked')
                                               for s in missing - today['prices'].keys())))
    if prior is None:
        _first_write(target, {k:v for k,v in today.items() if k!='factor_vintage'})
        return
    # The updater holds update.lock. Only today's outcomes sidecar may change,
    # and the previous file remains readable if serialization or replacement fails.
    tmp = target.with_suffix(f'.{os.getpid()}.tmp')
    try:
        with gzip.open(tmp, 'wt', encoding='utf8') as stream:
            json.dump({k:v for k,v in today.items() if k!='factor_vintage'}, stream, allow_nan=False, ensure_ascii=False, separators=(',', ':'))
        tmp.replace(target)
    finally:
        tmp.unlink(missing_ok=True)


def _round(x):
    return round(x, 4) if x is not None else None


def _average(values):
    return _round(fmean(values)) if values else None


def _path_risk(assets, daily):
    """Initially equal weight and no rebalancing. No NAV interpolation."""
    peak = 1.0
    mae = drawdown = 0.0
    entry = daily[0]['prices']
    for record in daily[1:]:
        if not record or any(not _positive(record['prices'].get(s)) for s in assets):
            return None
        nav = fmean(record['prices'][s] / entry[s] for s in assets)
        peak = max(peak, nav)
        mae = min(mae, nav - 1)
        drawdown = min(drawdown, nav / peak - 1)
    return (100*mae, 100*drawdown)


def _net(values, costs):
    return {str(c): _average([v-c/100 for v in values]) for c in costs}


def _summarize(rows, costs, *, split=True):
    """No mixing partial portfolios, unpaired benchmarks or incomplete drawdown paths."""
    matched = [r for r in rows if r['gross'] is not None]
    realized = [r['gross'] for r in matched]
    risks = [r['risk'] for r in matched if r['risk'] is not None]
    # Reserve dates before checking any future price. Missing exits must not
    # move an overlapping signal into the preselected calendar.
    scheduled = []
    for r in rows:
        if not scheduled or scheduled[-1]['exit'] <= r['entry']:
            scheduled.append(r)
    independent = [r for r in scheduled if r['gross'] is not None]
    result = dict(
        complete=len(matched), incomplete=len(rows) - len(matched),
        observations=sum(r['n'] for r in rows), priced=sum(r['priced'] for r in rows),
        gaps=dict(sum((r['gaps'] for r in rows), Counter())),
        mean_return_pct=_average(realized),
        non_overlapping_scheduled=len(scheduled),
        non_overlapping=len(independent),
        non_overlapping_mean_pct=_average([r['gross'] for r in independent]),
        non_overlapping_net_scenarios_pct=_net([r['gross'] for r in independent], costs),
        net_scenarios_pct=_net(realized, costs),
        suspect_price_paths=sum(r['gaps'][SUSPECT] for r in rows),
        matched_members=sum(r['matched_n'] for r in rows),
        match_eligible_members=sum(r['n'] for r in rows if r['control_method']==CONTROL_METHOD),
        control_priced=sum(r['control_priced'] for r in rows),
        control_gaps=dict(sum((r['control_gaps'] for r in rows), Counter())),
        control_suspect_price_paths=sum(r['control_suspects'] for r in rows),
        complete_paths=len(risks),
        worst_mae_pct=_round(min((x[0] for x in risks), default=None)),
        worst_drawdown_pct=_round(min((x[1] for x in risks), default=None)),
    )
    for prefix, samples in (('',matched), ('non_overlapping_',independent)):
        # Compare each benchmark on the very same dates as the strategy. Costs
        # are round trips on the strategy only; all excess fields are gross.
        for name in ('same_pool', 'reference'):
            diff = [r['gross']-r[name] for r in samples if r[name] is not None]
            result[prefix+name+'_pairs'] = len(diff)
            result[prefix+name+'_excess_pp'] = _average(diff)
    # The fully priced matched subset may survive a gap in an unmatched stock.
    # Use the identical calendar, with an independent completeness check.
    for prefix, samples in (('',rows), ('non_overlapping_',scheduled)):
        diff = [r['matched_spread'] for r in samples if r['matched_spread'] is not None]
        result[prefix+'matched_control_pairs'] = len(diff)
        result[prefix+'matched_control_excess_pp'] = _average(diff)
    if split:
        by_revision = defaultdict(list)
        for row in rows:
            by_revision[row['revision']].append(row)
        result['by_revision'] = {key:_summarize(subset,costs,split=False)
                                 for key,subset in by_revision.items()}
    return result


def _evaluate(panel, days, m, horizon, costs):
    grouped = defaultdict(list)
    paired = []
    late = incomplete = matured = no_pair = 0
    for i in range(len(days)-horizon-1):
        record = panel.get(days[i])
        if not record:
            continue
        matured += 1
        start, finish = i+1, i+1+horizon
        if not _on_time(record, m, days[i], days[start]):
            late += 1
            continue
        daily = [panel.get(d) for d in days[start:finish+1]]
        groups = record['groups']
        controls = record.get('controls', {}) if record.get('control_method')==CONTROL_METHOD else {}
        relevant = {s for members in groups.values() for s in members}
        relevant.update(s for pairs in controls.values() for s in pairs.values())
        if record.get('price_basis')=='qfq':
            from modules.monitor.adjusted_ranking import adjust_window
            if daily[-1] and 'factor_vintage' not in daily[-1]:
                daily[-1]=dict(daily[-1],factor_vintage={})
            daily=adjust_window(daily,days[start:finish+1],relevant)
        entries, exits = daily[0] or {}, daily[-1] or {}
        a, b = entries.get('prices', {}), exits.get('prices', {})
        priced = {s for s in relevant if _positive(a.get(s)) and _positive(b.get(s))}
        suspect = _suspect_paths(priced,daily)
        priced -= suspect
        returns = {k: fmean(100*(b[s]/a[s]-1) for s in v) if v and priced.issuperset(v) else None
                   for k, v in groups.items()}
        if not groups['steady'] or not groups['reference']:
            no_pair += 1
        elif returns['steady'] is not None and returns['reference'] is not None:
            paired.append(returns)
        else:
            incomplete += 1
        def price_gaps(missing):
            gaps = Counter()
            if missing & suspect:
                gaps[SUSPECT] = len(missing & suspect)
            for label, book, quote in (('entry', entries, a), ('exit', exits, b)):
                for s in missing - suspect:
                    if _positive(quote.get(s)):
                        continue
                    reason = book.get('gaps', {}).get(s, 'not_tracked' if book else 'session_missing')
                    gaps[f'{label}:{reason}'] += 1
            return gaps

        risk = {}
        for k, members in groups.items():
            if not members:
                continue
            missing = set(members) - priced
            key = frozenset(members)
            if not missing and key not in risk:
                risk[key] = _path_risk(key, daily)
            matches = controls.get(k, {})
            control_names = set(matches.values())
            spread = None
            if matches and matches.keys() <= priced and control_names <= priced:
                spread = fmean(100*(b[s]/a[s]-b[other]/a[other]) for s,other in matches.items())
            grouped[k].append(dict(entry=start, exit=finish, n=len(members), priced=len(members)-len(missing),
                                   revision=str(record.get('methods_revision') or 'legacy'),
                                   control_method=record.get('control_method'), matched_n=len(matches),
                                   matched_spread=spread, control_suspects=len(control_names & suspect),
                                   control_priced=len(control_names & priced),
                                   control_gaps=price_gaps(control_names - priced),
                                   gaps=price_gaps(missing), risk=risk.get(key), gross=returns[k], same_pool=returns['same_pool'],
                                   reference=returns['reference']))
    return dict(horizon=horizon, stored=len(panel), complete=len(paired), incomplete=incomplete,
                late=late, pending=len(panel)-matured, no_pair=no_pair,
                full_pool=sum(row['same_pool'] is not None for row in paired),
                mean_return_pct={k: _average([r[k] for r in paired]) if all(r[k] is not None for r in paired)
                                 else None for k in ('steady', 'reference', 'same_pool')},
                control_method=CONTROL_METHOD,
                groups={k: _summarize(rows, costs) for k, rows in grouped.items()})


def evaluate(folder, m, horizon):
    panel = _panel(folder, m)
    return _evaluate(panel, _calendar(panel, m), m, horizon, COST_BPS)


def _research(panel, days, m, costs):
    return [_evaluate(panel, days, m, h, costs) for h in HORIZONS]


def research(folder, m, costs=COST_BPS):
    """Offline CLI entry. No network access and no cache writes."""
    panel = _panel(folder, m)
    return _research(panel, _calendar(panel, m), m, costs)


def refresh_metrics(folder, market, end, *, now=None):
    """Scheduled only. Quote failures must not invalidate the already published board."""
    path = folder/f'{market}.evaluation.json'
    now = now or datetime.now(BJT)
    try:
        cached = json.loads(path.read_text())
    except (OSError, ValueError):
        cached = {}
    try:
        if now.tzinfo is None or now < _close(market, end) or not trading(market, end):
            return None
        if (cached.get('session_date', '') > str(end)
                or (cached.get('generated_at') and datetime.fromisoformat(cached['generated_at']) > now)):
            return None
        if (cached.get('version') == VERSION and cached.get('session_date') == str(end)
                and cached.get('schema') == SCHEMA
                and not _due(market, end, now, cached.get('tracking'))):
            return cached
        panel = _panel(folder, market, end)
        if end not in panel or datetime.fromisoformat(panel[end]['generated_at']) > now:
            return None
        checked = (panel[end].get('tracking') or {}).get('checked_at')
        if checked and datetime.fromisoformat(checked) > now:
            return None
        days = _calendar(panel, market)
        _track(folder, market, end, panel, days, now)
        results = _research(panel, days, market, COST_BPS)
        ui = [{k: v for k, v in row.items() if k not in ('groups','control_method')}
              for row in results if row['horizon'] in (5, 20)]
        stats = dict(session_date=str(end), version=VERSION, schema=SCHEMA, results=ui,
                     generated_at=now.isoformat(),
                     tracking=panel.get(end, {}).get('tracking'), research_results=results)
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(stats, allow_nan=False, ensure_ascii=False))
        tmp.replace(path)
        return stats
    except Exception:
        LOG.exception('Forward research unavailable for %s %s', market, end)
        return None
