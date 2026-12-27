"""Frozen, versioned close-to-close research. Only refresh_metrics can fetch quotes."""
import gzip
import json
import logging
import math
import os
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta
from statistics import fmean
from zoneinfo import ZoneInfo

from modules.ingestion.tencent_quote import fetch_quotes
from modules.market_sessions import HK_HALF_DAYS, us_close_at
from modules.monitor.slow_trend import BJT, VERSION, endpoint, trading

LOG = logging.getLogger(__name__)
HORIZONS = (5, 20, 60)
COST_BPS = (0, 20, 50)
MAX_EXTRA = 300  # Tencent fetch_quotes batches 100 names, up to three simultaneous requests.
SCHEMA = 5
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


def freeze(folder, data, board, candidates):
    """Only market data and strategy outputs. Never replace the first publication."""
    path = folder/'research'/data['market']/f"{data['session_date']}.{VERSION}.json.gz"
    if path.is_file():
        return
    clean = _pick(data, ('market', 'session_date', 'counts', 'sector_map', 'classifications',
                         'legacy', 'legacy_groups', 'signals', 'tracking', 'methods_revision', 'volume_schema',
                         'control_universe'))
    clean['rows'] = [_pick(r, ('symbol', 'name', 'sector', 'sector_source', 'sector_asof',
                               'cap', 'amount', 'prices', 'volume', 'cash_observed',
                               'cash_provider', 'cash_checked_at')) for r in data['rows']]
    fields = ('symbol', 'trend_score', 'score_rank', 'profile', 'components', 'flags',
              'institution_evidence', 'legacy_rank')
    book = dict(version=VERSION, generated_at=board['generated_at'], data=clean,
                candidates=[_pick(r, fields) for r in candidates])
    # Commit matches with the signal. Never reconstruct controls for a historic frozen book.
    # Current ranking code supplies the exact post-feature pool. A present
    # empty pool means no matches, never fall back to unfiltered input rows.
    control_rows = clean['rows']
    if 'control_universe' in clean:
        eligible = set(clean['control_universe'] or ())
        control_rows = [row for row in control_rows if row['symbol'] in eligible]
    clean['controls'] = _match_controls(control_rows, _groups(book))
    clean['control_method'] = CONTROL_METHOD
    _first_write(path, book)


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
    for r in data.get('signals', []):
        for tag in r['tags']:
            groups.setdefault('tag:' + tag, []).append(r['symbol'])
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
        if group.startswith('tag:'):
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
        if key not in CONTROL_GROUPS and not key.startswith('tag:'):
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
    record = dict(version=book['version'], generated_at=book['generated_at'], market=data['market'],
                  session_date=data['session_date'], groups=_groups(book), prices=closes, gaps=gaps)
    record.update(_pick(data, ('methods_revision', 'controls', 'control_method')))
    return record


def _read(path):
    with gzip.open(path, 'rt', encoding='utf8') as stream:
        return json.load(stream)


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


def _track(folder, m, end, panel, days, now):
    """Only the scheduled updater calls this. No historical or intraday repair."""
    target = folder/'research'/m/'outcomes'/f'{end}.{VERSION}.json.gz'
    if end not in panel or target.exists() or endpoint(m, now) != end:
        return
    today = panel[end]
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
    ordered = sorted(missing, key=lambda s: (priority[s], s))
    requested = ordered[:MAX_EXTRA]
    for s in ordered[MAX_EXTRA:]:
        today['gaps'][s] = 'request_cap'
    found = {}
    if requested:
        try:
            found = fetch_quotes(requested, m, timeout=2)
        except Exception:
            LOG.warning('Forward quote batch unavailable for %s', m, exc_info=True)
    timestamps = {}
    for s in requested:
        q = found.get(s)
        reason = _quote_reason(q, s, m, end, now)
        if reason:
            today['gaps'][s] = reason
        else:
            today['prices'][s] = q['price']
            today['gaps'].pop(s, None)
            timestamps[s] = q['timestamp']
    today['tracking'] = dict(checked_at=now.isoformat(), source='Tencent', extra_timestamps=timestamps,
                             pending=len(priority), requested=len(requested), recovered=len(timestamps),
                             gaps=dict(Counter(today['gaps'][s] for s in missing - timestamps.keys())))
    _first_write(target, today)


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
        entries, exits = daily[0] or {}, daily[-1] or {}
        a, b = entries.get('prices', {}), exits.get('prices', {})
        controls = record.get('controls', {}) if record.get('control_method')==CONTROL_METHOD else {}
        relevant = {s for members in groups.values() for s in members}
        relevant.update(s for pairs in controls.values() for s in pairs.values())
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
        risk = {}
        for k, members in groups.items():
            if not members:
                continue
            missing = set(members) - priced
            gaps = Counter()
            if missing & suspect:
                gaps[SUSPECT] = len(missing & suspect)
            for label, book, quote in (('entry', entries, a), ('exit', exits, b)):
                for s in missing - suspect:
                    if _positive(quote.get(s)):
                        continue
                    reason = book.get('gaps', {}).get(s, 'not_tracked' if book else 'session_missing')
                    gaps[f'{label}:{reason}'] += 1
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
                                   gaps=gaps, risk=risk.get(key), gross=returns[k], same_pool=returns['same_pool'],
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
    try:
        cached = json.loads(path.read_text())
        if (cached.get('version') == VERSION and cached.get('session_date') == str(end)
                and cached.get('schema') == SCHEMA):
            return cached
    except (OSError, ValueError):
        pass
    try:
        panel = _panel(folder, market, end)
        days = _calendar(panel, market)
        _track(folder, market, end, panel, days, now or datetime.now(BJT))
        results = _research(panel, days, market, COST_BPS)
        ui = [{k: v for k, v in row.items() if k not in ('groups','control_method')}
              for row in results if row['horizon'] in (5, 20)]
        stats = dict(session_date=str(end), version=VERSION, schema=SCHEMA, results=ui,
                     generated_at=(now or datetime.now(BJT)).isoformat(),
                     tracking=panel.get(end, {}).get('tracking'), research_results=results)
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(stats, allow_nan=False, ensure_ascii=False))
        tmp.replace(path)
        return stats
    except Exception:
        LOG.exception('Forward research unavailable for %s %s', market, end)
        return None
