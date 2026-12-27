"""Frozen 7/30-calendar-day Agent export from existing Trend archives (read-only)."""

from __future__ import annotations

import argparse
import json
import math
import sys
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import median as sample_median
from agent_research_focus import build_focus
from agent_market_extensions import build_extensions, check_hk_window, hk_reference
from agent_market_calendar import archived_session, closed_reason, SOURCES
from modules.market_sessions import us_last_completed, us_is_session, CALENDAR_SOURCE

from generate_agent_snapshot import (NEW_YORK, SHANGHAI, classify_stock_asset, verified_hk_product,
                                     amount_symbol, session_turnover, verified_turnover, attach_industries,
                                     us_amount_evidence, us_archive_amount, qfq_enabled, qfq_records, qfq_closes,
                                     epoch_iso, immutably_create, number, read_json,
                                     readonly_db, utc_naive_iso, macro_freshness)

MAX_BYTES = 300_000  # existing period payload plus up to 100 KB research focus


def archive_session(market, archive_day, source=None):
    """US archive dates are UTC ingestion dates, not NY trade dates.

    The existing US EOD writer runs just after 00:00 UTC and archives the
    preceding New York session. `updated_at` is a write timestamp, not a
    vendor-confirmed exchange timestamp, so it must not define the session.
    """
    return archived_session(market, archive_day, source)


def amount_measure(value, source, *, verified_zero=False):
    value = number(value)
    if value is None or value < 0:
        return None, 'missing', 'amount not supplied by archive'
    if value == 0 and not verified_zero:
        return None, 'missing', f'{source}: zero is an unverified default, not confirmed no trading'
    return value, 'verified_zero' if value == 0 else 'observed', None


def baseline_quality(market_sessions, baseline, target):
    """An earlier close is valid only if no observed market session was skipped."""
    missed = [day for day in market_sessions if baseline < day <= target]
    return ('aligned' if not missed else 'missing_asset_bars', len(missed))


def excluded_summary(row):
    fields = ('market', 'symbol', 'asset_type',
              'product_metadata', 'return_pct', 'archive_date', 'asset_session_date',
              'market_reference_session', 'session_gap', 'eligibility_status',
              'exclusion_reason', 'actual_baseline_date', 'baseline_quality',
              'window_start_target', 'source', 'data_asof')
    return {key: row[key] for key in fields if key in row}


def _baseline(points, target, max_lag):
    return next(((day, row) for day, row in reversed(points) if day <= target and
                 (target - day).days <= max_lag), None)


def _return(points, days):
    """Mirror TrendCalculator's calendar-day anchor and corporate-action sanity gate."""
    if not points:
        return None, None
    end, latest = points[-1]
    base = _baseline(points[:-1], end - timedelta(days=days),
                     max(4, min(14, round(days * .1) + 3)))
    if not base:
        return None, None
    price, old = number(latest['close']), number(base[1]['close'])
    window = [(day, number(row['close'])) for day, row in points if base[0] <= day <= end]
    suspicious = any(current / previous >= 2.5 or current / previous <= .4
                     for (_, previous), (_, current) in zip(window, window[1:]) if previous and current)
    if not price or not old or suspicious:
        return None, base[0].isoformat()
    return round((price / old - 1) * 100, 3), base[0].isoformat()


def _qfq_window(points, record, market, end, days):
    """The same exchange-calendar anchors and adjusted path gate as the close board."""
    from modules.monitor.market_board import period_base
    base = period_base(market, end, days)
    middle = period_base(market, end, days // 2)
    raw = [(day, number(row['close'])) for day, row in points if base <= day <= end]
    if not raw or raw[0][0] != base:
        return None, base, None, None, 'missing_exact_session_baseline'
    adjusted, reason = qfq_closes(record, raw)
    if reason:
        return None, base, None, None, reason
    def gain(start, finish):
        return round(100 * (adjusted[finish] / adjusted[start] - 1), 3)
    earlier = recent = None
    if base < middle < end and middle in adjusted:
        earlier, recent = gain(base, middle), gain(middle, end)
    return gain(base, end), base, earlier, recent, None


def _stock_catalog(root):
    result = defaultdict(lambda: {'asset_type': None, 'listing_status': None,
                                  'industries': [], 'concepts': []})
    path = root / 'data/meta.db'
    if not path.exists():
        return result
    with closing(readonly_db(path)) as db:
        for row in db.execute('SELECT symbol,asset_type,listing_status FROM asset'):
            result[row['symbol']]['asset_type'] = row['asset_type']
            result[row['symbol']]['listing_status'] = row['listing_status']
        for row in db.execute('SELECT l.symbol,i.name FROM asset_industry_link l JOIN industry i ON i.code=l.industry_code'):
            result[row['symbol']]['industries'].append(row['name'])
        for row in db.execute('SELECT l.symbol,c.name FROM asset_concept_link l JOIN concept c ON c.code=l.concept_code'):
            result[row['symbol']]['concepts'].append(row['name'])
    return result


def _stock_trend_scores(days,only_market=''):
    # Same service used by /api/trend. Its rising-only selection is supplemented
    # below with negative returns from the same TrendDailyBar history.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from modules.monitor.trend_service import TrendCalculator
    result = TrendCalculator.calculate_trend(days=days, topn_override=20,only_market=only_market)
    return {(market, str(item.get('symbol'))): number(item.get('trend_score'))
            for market, items in result.items() if isinstance(items, list)
            for item in items if isinstance(item, dict)}


def _rank(rows, limit):
    for direction, selected in (('up', sorted((r for r in rows if r['return_pct'] > 0),
                                             key=lambda r: r['return_pct'], reverse=True)[:limit]),
                                ('down', sorted((r for r in rows if r['return_pct'] < 0),
                                               key=lambda r: r['return_pct'])[:limit])):
        for rank, row in enumerate(selected, 1):
            row['direction'], row['rank'] = direction, rank
            yield row


def _amount_window(market, symbol, points, baseline, days, records, now):
    """Keep the original bar if usable. Compare halves within a single dated source."""
    end, last = points[-1]
    latest, status, reason = (us_archive_amount(last,end,now) if market=='US' else
                              amount_measure(last['amount'], last['source']))
    source, checked = last['source'], utc_naive_iso(last['updated_at'])
    code = amount_symbol(market, symbol)
    series = defaultdict(list)
    conflict = False
    verified = {}
    for day, bar in points:
        if market in ('CN', 'HK', 'US') and day < baseline:
            continue
        value = number(bar['amount'])
        if market=='US':
            value, quality, _ = us_archive_amount(bar, day, now)
            if quality!='observed':
                value = None
        if value is not None and value > 0 and bar['source'] == last['source']:
            series[('archive', last['source'])].append((day, value))
        if market not in ('CN', 'HK', 'US'):
            continue
        match = us_amount_evidence if market=='US' else verified_turnover
        evidence = match(records, code, day, number(bar['close']), now)
        if evidence:
            amount, provider, stamp = evidence
            # Preserve an existing US amount. A different endpoint would make
            # an alternate series inconsistent with the displayed cash figure.
            if market=='US' and day==end and latest is not None and not math.isclose(
                    latest,amount,rel_tol=0,abs_tol=.005):
                conflict = True
                continue
            if market=='US' and day==end and latest is not None and status=='archive_unverified':
                status='observed'
                verified=dict(amount_verified_by=provider,amount_verified_at=stamp)
            series[('supplement', provider)].append((day, amount))
            if day == end and latest is None:
                latest, status, reason, source, checked = amount, 'observed', None, provider, stamp
        elif day == end and latest is None and (code, str(day)) in records:
            reason += '; turnover evidence failed price or cutoff check'

    split = end - timedelta(days=days // 2)
    change = basis = None
    if latest is not None and market != 'CF':
        # A complete alternative series may explain the change even if the most
        # recent positive archive amount was kept. Disclose its source separately.
        for (_, provider), observations in sorted(series.items()):
            if observations[-1][0] != end:
                continue
            early = [(d, v) for d, v in observations if d <= split][-3:]
            late = [(d, v) for d, v in observations if d > split][-3:]
            if min(len(early), len(late)) < 2:
                continue
            change = round((sum(v for _, v in late) / len(late) /
                            (sum(v for _, v in early) / len(early)) - 1) * 100, 2)
            basis = dict(early_observed_days=len(early), late_observed_days=len(late),
                         early_dates=[str(d) for d, _ in early], late_dates=[str(d) for d, _ in late],
                         source=provider, method='mean of up to three same-source observed bars per half')
            break
    result = dict(**verified, amount_latest=latest, amount_status=status, amount_missing_reason=reason,
                  amount_source=source, amount_change_pct=change, amount_change_basis=basis,
                  amount_change_missing_reason=None if change is not None else
                  'conflicting US endpoint amount; archived figure retained' if conflict else
                  'latest amount unverified or insufficient comparable historical amount bars')
    if market in ('CN', 'HK', 'US'):
        result.update(amount_source=source if latest is not None else None,
                      amount_source_checked_at=checked if latest is not None else None)
    return result


def stock_period(root, days, now, scores, allow_late_verified_backfill=False):
    path = root / 'data/ledger.db'
    if not path.exists():
        return [], [{'domain': 'stocks_and_commodities', 'quality': 'missing', 'missing_reason': 'ledger.db unavailable'}]
    catalog = _stock_catalog(root)
    adjusted = qfq_enabled(root)
    from agent_security_identity import catalog_type, canonical_symbol
    catalog_types = {symbol: meta['asset_type'] for symbol, meta in catalog.items()}
    with closing(readonly_db(path)) as db:
        raw = db.execute('SELECT date,market,symbol,name,close,amount,turnover_rate,source,updated_at '
                         'FROM trenddailybar WHERE date>=? AND close>0',
                         ((now.date() - timedelta(days=days + 25)).isoformat(),)).fetchall()
        seen = defaultdict(dict)
        preference = {'agent_us_verified_close':5, 'heatmap': 4, 'daily_hot': 3, 'commodity': 3, 'trend_pool_refresh_eod': 1}
        local_now = now.astimezone(SHANGHAI)
        today = local_now.date().isoformat()
        incomplete_markets = set()
        skipped = defaultdict(set)
        for row in raw:
            written = utc_naive_iso(row['updated_at'])
            if (written and datetime.fromisoformat(written) > now.astimezone(timezone.utc)
                    and not (allow_late_verified_backfill and row['source']=='agent_us_verified_close')):
                # A historical replay must not see rows backfilled after its cutoff.
                continue
            # A/H and commodity bars from a morning trading session are not a
            # completed close. The month-end 10:00 report excludes them.
            if row['market'] in ('CN', 'HK', 'CF') and row['date'] == today and local_now.hour < 17:
                incomplete_markets.add(row['market'])
                continue
            if row['date'] > today:
                continue
            if (row['market'] == 'HK' or (adjusted and row['market'] == 'CN')) and closed_reason(
                    row['market'], date.fromisoformat(row['date'])):
                skipped[row['market']].add(row['date'])
                continue
            key = (row['market'], str(row['symbol']))
            point_day = archive_session(row['market'],row['date'],row['source']).isoformat()
            if row['market']=='US' and point_day > str(us_last_completed(now)):
                continue
            if adjusted and row['market'] in ('CN','HK','US') and (
                    not written or (row['market']=='US' and not us_is_session(date.fromisoformat(point_day)))):
                continue
            prior = seen[key].get(point_day)
            if prior is None or preference.get(row['source'], 0) > preference.get(prior['source'], 0):
                seen[key][point_day] = row
        latest_market = {}
        for (market, _), by_day in seen.items():
            last = max(by_day)
            latest_market[market] = max(last, latest_market.get(market, last))
        persistence = defaultdict(set)
        for row in db.execute('SELECT date,market,symbol FROM trendseedpool WHERE date>=?',
                              ((now.date() - timedelta(days=days)).isoformat(),)):
            if row['market'] == 'HK' and (row['date'] > today or closed_reason(row['market'], date.fromisoformat(row['date'])) or (row['date'] == today and local_now.hour < 17)):
                continue
            persistence[(row['market'], str(row['symbol']))].add(row['date'])
    market_sessions = defaultdict(set)
    for (market, _), by_day in seen.items():
        market_sessions[market].update(date.fromisoformat(day) for day in by_day)
    actual_reference = {market:max(sessions) for market,sessions in market_sessions.items() if sessions}
    if market_sessions.get('HK'):
        market_sessions['HK'].add(date.fromisoformat(hk_reference(now)))
    if adjusted and market_sessions.get('CN'):
        from agent_market_calendar import last_session
        market_sessions['CN'].add(last_session('CN', local_now.date() - timedelta(days=int(local_now.hour < 17))))
    if market_sessions.get('US'):
        day = min(market_sessions['US'])
        while day <= us_last_completed(now):
            if us_is_session(day): market_sessions['US'].add(day)
            day += timedelta(days=1)
    reference = {market: max(sessions) for market, sessions in market_sessions.items() if sessions}
    turnover = {}
    factors = {}
    for m in ('CN', 'HK', 'US'):
        if market_sessions.get(m):
            if adjusted:
                factors[m] = qfq_records(root, m, reference[m], now)
            lo = reference[m] - timedelta(days=days + max(4, min(14, round(days * .1) + 3)))
            turnover[m] = session_turnover(root, m, [d for d in market_sessions[m] if d >= lo],
                                            {s for venue, s in seen if venue == m}, now)
    groups, health, excluded = defaultdict(list), [], defaultdict(list)
    for market in ('CN', 'HK', 'US', 'CF'):
        last = reference.get(market)
        latest_count = len({canonical_symbol(m,symbol) for (m, symbol), points in seen.items()
                            if m == market and last and last.isoformat() in points})
        health.append({'domain': f'stocks_{market}' if market != 'CF' else 'commodities',
                       'data_asof': actual_reference.get(market).isoformat() if actual_reference.get(market) else None,
                       'expected_session_date': str(us_last_completed(now)) if market=='US' else None,
                       'market_reference_session': last.isoformat() if last and market != 'CF' else None,
                       'archive_reference_date': last.isoformat() if last and market == 'CF' else None,
                       'calendar_basis': ('CF archive date; exchange session not verified' if market == 'CF' else
                                          CALENDAR_SOURCE if market=='US' else 'observed market-wide TrendDailyBar sessions; not an official exchange calendar'),
                       'coverage_pool': 'TrendDailyBar candidate archive; not full market',
                       'latest_session_security_count': latest_count,
                       'latest_session_coverage_status': 'sufficient' if latest_count >= 10 else 'insufficient',
                       'quality': 'partial' if last else 'missing',
                       'stale': (actual_reference.get(market) != us_last_completed(now)) if market=='US' else not last or (now.date() - last).days > 5,
                       'missing_reason': ('US archive misses latest completed exchange session' if market=='US' and actual_reference.get(market)!=us_last_completed(now)
                                          else 'latest US session has fewer than 10 securities' if market=='US' and latest_count < 10
                                          else None if last else 'no historical bars')})
        if market == 'HK':
            health[-1].update(excluded_closed_dates=sorted(skipped[market]), calendar_basis='TrendDailyBar excluding closures: ' + SOURCES[market])
            health[-1]['expected_session_date'] = hk_reference(now)
            if actual_reference.get(market) != date.fromisoformat(hk_reference(now)):
                health[-1].update(stale=True, missing_reason='HK archive misses latest completed session')
        if adjusted and market == 'CN' and last:
            health[-1].update(expected_session_date=str(last), calendar_basis=SOURCES[market])
            if actual_reference.get(market) != last:
                health[-1].update(stale=True, missing_reason='CN archive misses latest completed session')
    for (market, symbol), by_day in seen.items():
        if market not in ('CN', 'HK', 'US', 'CF'):
            continue
        points = sorted((date.fromisoformat(day), row) for day, row in by_day.items())
        end, latest = points[-1]
        market_date = reference.get(market)
        asset_session = end
        if not market_date:
            continue
        session_gap = sum(asset_session < session <= market_date for session in market_sessions[market])
        asset_type, asset_source = classify_stock_asset(symbol, latest['name'], catalog_type(market,symbol,catalog_types),market)
        equity_qfq = adjusted and market != 'CF' and asset_type not in (
            'ETF','LEVERAGED_ETF','CLOSED_END_FUND','PREFERRED')
        if equity_qfq and not session_gap:
            record = factors[market].get(amount_symbol(market, symbol))
            change, base, second_half, first_half, reason = _qfq_window(points, record, market, market_date, days)
            if reason:
                excluded[market].append(dict(market=market, symbol=symbol, asset_type=asset_type,
                    asset_session_date=str(end), market_reference_session=str(market_date), session_gap=0,
                    return_pct=None, eligibility_status='insufficient_history' if reason.startswith('missing_')
                    else 'unverified_adjustment', exclusion_reason=reason, window_start_target=str(base),
                    actual_baseline_date=str(base) if reason != 'missing_exact_session_baseline' else None))
                continue
            baseline = str(base)
        elif equity_qfq:
            change = baseline = None
        else:
            change, baseline = _return(points, days)
        if change is None:
            if session_gap:
                excluded[market].append({'market': market, 'symbol': symbol, 'name': latest['name'],
                    'asset_session_date': asset_session.isoformat(),
                    'market_reference_session': market_date.isoformat(), 'archive_date': end.isoformat(),
                    'session_gap': session_gap, 'return_pct': None,
                    'eligibility_status': ('suspended' if str(catalog[symbol].get('listing_status') or '').upper()
                                           in ('SUSPENDED', 'HALTED') else 'lagged'),
                    'is_latest_eligible': False,
                    'exclusion_reason': 'no current close and no comparable historical baseline',
                    'source': f'Trade_db TrendDailyBar:{latest["source"]}',
                    'data_asof': utc_naive_iso(latest['updated_at'])})
            continue
        meta = catalog[symbol]
        baseline_session = date.fromisoformat(baseline)
        target_session = market_date - timedelta(days=days)
        base_status, missing_base_sessions = baseline_quality(
            market_sessions[market], baseline_session, target_session)
        listing_status = str(meta.get('listing_status') or '').upper()
        verified_product = verified_hk_product(symbol) if market=='HK' else None
        if verified_product and verified_product['counter_status'].startswith('terminated_'):
            eligibility = 'suspended'
            exclusion_reason = ('HKEX terminated this trading counter on 2026-09-18; '
                                'historical product identity retained, current ranking prohibited')
        elif session_gap:
            eligibility = 'suspended' if listing_status in ('SUSPENDED', 'HALTED') else 'lagged'
            exclusion_reason = (f'last valid session {asset_session} is {session_gap} observed trading sessions '
                                f'behind market reference {market_date}; archive has no verified current close')
        elif base_status != 'aligned':
            eligibility = 'insufficient_history'
            exclusion_reason = (f'baseline {baseline_session} skips {missing_base_sessions} observed market '
                                f'session(s) before target {target_session}')
        else:
            eligibility, exclusion_reason = 'eligible', None
        if asset_type=='PREFERRED' and eligibility=='eligible':
            eligibility,exclusion_reason='non_stock_instrument','preferred excluded from ordinary-stock ranking'
        if verified_product and verified_product.get('product_type') in ('INVERSE_ETF','LEVERAGED_LONG_ETF'):
            eligibility, exclusion_reason = 'non_stock_instrument', 'leveraged or inverse ETF excluded from ordinary-stock ranking'
        if market == 'CF':
            asset_type, asset_source = 'COMMODITY_FUTURE', 'Trade_db CF archive'
        turnover_fields = _amount_window(market, symbol, points, baseline_session, days,
                                         turnover.get(market, {}), now)
        if not equity_qfq:
            first_half, _ = _return(points, days // 2)
            if first_half is not None and change is not None:
                second_half = round(((1 + change / 100) / (1 + first_half / 100) - 1) * 100, 3)
            else:
                second_half = None
        ignore_score = market in incomplete_markets or any(day > end.isoformat() for day in skipped[market])
        score = None if ignore_score else scores.get((market, symbol))
        row = {'market': market, 'symbol': symbol, 'name': latest['name'],
               'asset_type': asset_type, 'asset_type_source': asset_source,
               'product_metadata': verified_product,
               'return_pct': change, 'trend_score': score,
               'trend_score_missing_reason': (None if score is not None else
                   'closed-session or incomplete bars excluded; live Trend score not comparable' if ignore_score else
                   'not selected by rising-only Trend algorithm'),
               'price': number(latest['close']), 'price_adjustment': 'unknown_from_existing_archive',
               'volume_change_pct': None, **turnover_fields,
               'amount_currency': {'CN': 'CNY', 'HK': 'HKD', 'US': 'USD', 'CF': None}.get(market),
               'amount_unit': 'quote_currency' if market != 'CF' else None,
               'amount_observed_at': asset_session.isoformat() if turnover_fields['amount_latest'] is not None else None,
               'amount_timestamp_basis': ('NY session date; amount_source_checked_at is observation check time' if market=='US'
                                          else 'exchange_session_date; source_checked_at is ingestion time' if market in ('CN','HK')
                                          else 'archive_session_date_only; DB updated_at is ingestion time'),
               'relative_strength_pct': None,
               'relative_strength_basis': 'same-market candidate median',
               'window_start_target': target_session.isoformat(),
               'baseline_date': baseline, 'window_end': end.isoformat(),
               'actual_baseline_date': baseline_session.isoformat(),
               'baseline_gap_days': (target_session - baseline_session).days,
               'baseline_quality': base_status,
               'window_basis': (f'{days} calendar archive days; CF exchange session unverified' if market == 'CF' else
                                f'{days} calendar days ending at market reference session; earlier baseline only if no observed market session skipped'),
               'session_date': asset_session.isoformat() if market != 'CF' else None,
               'archive_date': latest['date'],
               'archive_reference_date': market_date.isoformat() if market == 'CF' else None,
               'market_reference_session': market_date.isoformat() if market != 'CF' else None,
               'asset_session_date': asset_session.isoformat() if market != 'CF' else None,
               'session_gap': session_gap if market != 'CF' else None,
               'archive_gap': session_gap if market == 'CF' else None,
               'eligibility_status': eligibility, 'is_latest_eligible': eligibility == 'eligible',
               'exclusion_reason': exclusion_reason,
               'data_asof': utc_naive_iso(latest['updated_at']),
               'source': f'Trade_db TrendDailyBar:{latest["source"]}',
               'coverage_pool': 'TrendDailyBar candidate archive; not full market',
               'industries': meta['industries'][:3], 'concepts': meta['concepts'][:5],
               'persistence': {'trend_seed_days': len(persistence[(market, symbol)]),
                               'observed_bar_days': len(points)},
               'phase_returns_pct': {'recent_half': first_half, 'earlier_half': second_half},
               'quality': 'partial', 'stale': (asset_session != us_last_completed(now) if market=='US' else (now.date() - asset_session).days > 5) or eligibility != 'eligible',
               'missing_reason': 'unadjusted/adjustment status unverified' }
        if equity_qfq:
            row.update(price_adjustment='qfq', adjustment_source=record['source'],
                       adjustment_checked_at=record['checked_at'], trend_score=None, trend_score_missing_reason=None,
                       missing_reason='missing exact midpoint close' if first_half is None else None)
        if eligibility == 'eligible':
            if market in ('CN','HK','US'):
                row['rank_group'] = 'funds' if asset_type in ('ETF','LEVERAGED_ETF','CLOSED_END_FUND') else 'equities'
            groups[(market, row.get('rank_group'))].append(row)
        else:
            excluded[market].append(excluded_summary(row))
    for item in health:
        market = item['domain'].replace('stocks_', '') if item['domain'].startswith('stocks_') else 'CF'
        item['excluded_count'] = len(excluded[market])
        if adjusted and market != 'CF':
            counts = Counter(r['exclusion_reason'] for r in excluded[market] if r.get('eligibility_status')
                             in ('unverified_adjustment', 'insufficient_history'))
            item['qfq_exclusions'] = {k: v for k, v in counts.items() if k.startswith(('qfq_', 'missing_exact_'))}
            item['qfq_eligible'] = len({(canonical_symbol(market, r['symbol']), r['asset_type'])
                                        for r in groups.get((market, 'equities'), ())})
            if not item['qfq_eligible'] and item['qfq_exclusions'] and not item.get('missing_reason'):
                item.update(missing_reason='no ordinary equities with a verified QFQ window')
        limit = (25 if market in ('CN', 'US') else 12 if market == 'HK' else 3) if days == 7 else 10
        item['excluded_candidates'] = sorted(excluded[market], key=lambda r: abs(r['return_pct'] or 0), reverse=True)[:limit]
    output = []
    for (market, rank_group), rows in groups.items():
        from agent_security_identity import deduplicate
        rows = deduplicate(rows)
        ordered = sorted(r['return_pct'] for r in rows)
        equity_qfq = adjusted and rank_group == 'equities'
        median = sample_median(ordered) if equity_qfq else ordered[len(ordered) // 2]
        phases = {}
        for phase in ('earlier_half', 'recent_half'):
            values = sorted(r['phase_returns_pct'][phase] for r in rows
                            if r['phase_returns_pct'][phase] is not None)
            phases[phase] = (sample_median(values) if equity_qfq else values[len(values) // 2]) if values else None
        for row in rows:
            if equity_qfq:
                change = row['return_pct']
                row['trend_score'] = round(50 * (bisect_left(ordered, change) +
                                                  bisect_right(ordered, change)) / len(ordered), 2)
            row['relative_strength_pct'] = round(row['return_pct'] - median, 3)
            early, recent = row['phase_returns_pct']['earlier_half'], row['phase_returns_pct']['recent_half']
            row['relative_strength_rotation_pct'] = (
                round((recent - phases['recent_half']) - (early - phases['earlier_half']), 3)
                if early is not None and recent is not None and all(v is not None for v in phases.values()) else None)
        output.extend(_rank(rows, 2 if rank_group == 'funds' else 8 if market != 'CF' else 6))
    attach_industries(root,output,now)
    return output, health


def crypto_period(path, days, now):
    if not path.exists():
        return [], [{'domain': 'crypto', 'quality': 'missing', 'missing_reason': 'crypto_trend.sqlite unavailable'}]
    output, health = [], []
    with closing(readonly_db(path)) as db:
        for market in ('spot', 'futures', 'onchain'):
            hr = db.execute('SELECT updated,payload FROM health WHERE component=?', (market,)).fetchone()
            hp = json.loads(hr['payload']) if hr else {}
            selected = set(hp.get('crypto_selected_symbols', hp.get('selected_symbols')) or []) if market != 'onchain' else None
            age = now.timestamp() - hr['updated'] if hr else None
            health.append({'domain': f'crypto_{market}', 'data_asof': epoch_iso(hr['updated']) if hr else None,
                           'quality': 'partial' if hr and age is not None and age >= -300 else 'missing',
                           'stale': age is None or age > 900 or age < -300,
                           'coverage_pool': 'discovered contracts' if market == 'onchain' else 'Binance 24h quote-volume Top 150',
                           'missing_reason': None if hr else 'health unavailable'})
            rows = db.execute('SELECT a.payload,s.payload AS security FROM assets a LEFT JOIN security s ON a.id=s.id WHERE a.market=?',
                              (market,)).fetchall()
            candidates = []
            for raw in rows:
                item = json.loads(raw['payload'])
                if selected is not None and item.get('symbol') not in selected:
                    continue
                updated = number(item.get('updated'))
                if not updated or abs(now.timestamp() - updated) > 900:
                    continue
                security = json.loads(raw['security']) if raw['security'] else {}
                status = security.get('status', 'unknown')
                if market == 'onchain':
                    if status == 'blocked' or (number(item.get('liquidity')) or 0) < 50_000 or (number(item.get('volume_24h')) or 0) < 50_000:
                        continue
                    if status == 'pass' and ((number(security.get('expires_at')) or 0) < now.timestamp() or security.get('pair') != item.get('pair')):
                        status = 'unknown'
                source = 'dex:' + str(item.get('pair') or '') if market == 'onchain' else 'binance'
                target = updated - days * 86400
                base = db.execute('SELECT ts,price FROM bars WHERE id=? AND source=? AND ts<=? ORDER BY ts DESC LIMIT 1',
                                  (item['id'], source, target)).fetchone()
                if not base or target - base['ts'] > 3700 or not number(base['price']) or not number(item.get('price')):
                    continue
                change = round((item['price'] / base['price'] - 1) * 100, 3)
                if market == 'onchain' and (change > 1000 or change < -90):
                    continue
                candidates.append({'market': market, 'exchange': 'Binance' if market != 'onchain' else None,
                                   'asset_type': {'spot': 'SPOT', 'futures': 'PERPETUAL', 'onchain': 'ONCHAIN_TOKEN'}[market],
                                   'symbol': item.get('symbol'), 'chain': item.get('chain') if market == 'onchain' else None,
                                   'contract_address': item.get('address') if market == 'onchain' else None,
                                   'return_pct': change, 'trend_score': None,
                                   'trend_score_missing_reason': 'crypto Trend API does not expose a comparable trend score',
                                   'price': number(item.get('price')), 'price_adjustment': 'not_applicable',
                                   'volume_24h': number(item.get('volume_24h')),
                                   'volume_change_pct': None,
                                   'volume_change_missing_reason': 'historical comparable turnover series is not archived',
                                   'liquidity': number(item.get('liquidity')) if market == 'onchain' else None,
                                   'security_status': status if market == 'onchain' else None,
                                   'relative_strength_pct': None, 'relative_strength_basis': 'same-market candidate median',
                                   'window_start_target': epoch_iso(target), 'baseline_date': epoch_iso(base['ts']),
                                   'window_end': epoch_iso(updated), 'session_date': None,
                                   'data_asof': epoch_iso(updated), 'source': item.get('price_source') or source,
                                   'coverage_pool': 'discovered contracts' if market == 'onchain' else 'Binance 24h quote-volume Top 150',
                                   'quality': 'partial' if status in ('unknown', 'review') and market == 'onchain' else 'ok',
                                   'stale': False, 'missing_reason': 'security unverified' if status in ('unknown', 'review') and market == 'onchain' else None})
            if candidates:
                ordered = sorted(r['return_pct'] for r in candidates)
                median = ordered[len(ordered) // 2]
                for row in candidates:
                    row['relative_strength_pct'] = round(row['return_pct'] - median, 3)
            output.extend(_rank(candidates, 5))
    return output, health


def macro_period(root, days, now):
    payload = read_json(root / 'data/macro_dashboard_snapshot.json', {})
    result = []
    for item in payload.get('global_assets', []):
        change = number((item.get('changes') or {}).get(f'{days}d'))
        if change is None:
            continue
        result.append({'market': 'GLOBAL', 'symbol': item.get('id'), 'name': item.get('name'),
                       'asset_type': 'INDEX' if item.get('kind') == '指数' else 'ETF',
                       'return_pct': change, 'trend_score': None, 'relative_strength_pct': None,
                       'relative_strength_basis': 'global index/ETF candidate median',
                       'price': number(item.get('value')), 'price_adjustment': item.get('price_adjustment') or 'unknown_from_source',
                       'listing_market': item.get('listing_market'), 'currency': item.get('currency'),
                       'window_start_target': (date.fromisoformat(str(item['asof'])[:10]) - timedelta(days=days)).isoformat(),
                       'baseline_date': None, 'window_end': str(item['asof'])[:10],
                       'session_date': str(item['asof'])[:10], 'data_asof': item.get('asof'),
                       'source': item.get('source'), 'coverage_pool': 'macro dashboard global-assets watchlist',
                       'quality': 'partial', 'stale': (now.date() - date.fromisoformat(str(item['asof'])[:10])).days > 7,
                       'missing_reason': 'source cache omits exact baseline date and adjustment status'})
    for row in result:
        check_hk_window(row, hk_reference(now))
    result = [r for r in result if not r['stale']]
    if result:
        ordered = sorted(r['return_pct'] for r in result)
        median = ordered[len(ordered) // 2]
        for row in result:
            row['relative_strength_pct'] = round(row['return_pct'] - median, 3)
    rates = []
    for item in payload.get('macro', []):
        if item.get('id') not in ('DGS2', 'DGS10', 'DFII10', 'DFEDTARU', 'DTWEXBGS'):
            continue
        status, stale, reason, expected = macro_freshness(
            item.get('id'), item.get('asof'), payload.get('macro_checked_at'), now)
        window = (item.get('yield_windows') or {}).get(str(days)) or {}
        bp = number(window.get('change_bp')) if not stale and window.get('end_date') == item.get('asof') else None
        rates.append({'symbol': item.get('id'), 'name': item.get('name'),
                      'period_change_bp': bp, 'baseline_date': window.get('baseline_date') if bp is not None else None,
                      'baseline_value': window.get('baseline_value') if bp is not None else None,
                      'value': number(item.get('value')), 'unit': item.get('unit'),
                      'period_return_pct': None, 'data_asof': item.get('asof'),
                      'source_checked_at': item.get('source_checked_at') or epoch_iso(payload.get('macro_checked_at')),
                      'expected_observation_date': expected, 'source': item.get('source'),
                      'quality': 'stale' if stale else 'ok' if bp is not None else 'partial', 'stale': stale,
                      'stale_reason': reason if stale else None,
                      'missing_reason': None if bp is not None else reason or 'no verified same-window change'})
    return list(_rank(result, 8)), rates


def build(root, crypto_db, days, now, scores=None):
    from modules.quant.export import summary as quant_summary
    if days not in (7, 30):
        raise ValueError('period must be 7 or 30 calendar days')
    scores = _stock_trend_scores(days,only_market='CF' if qfq_enabled(root) else '') if scores is None else scores
    stocks, stock_health = stock_period(root, days, now, scores)
    crypto, crypto_health = crypto_period(crypto_db, days, now)
    global_assets, rates = macro_period(root, days, now)
    if not stocks or not crypto:
        raise ValueError('stock or crypto history missing; refusing pseudo-complete period snapshot')
    all_health = stock_health + crypto_health
    macro_cache = read_json(root / 'data/macro_dashboard_snapshot.json', {})
    macro_checked = number(macro_cache.get('refreshed_at'))
    all_health.append({'domain': 'macro', 'data_asof': epoch_iso(macro_checked),
                       'coverage_pool': 'global-assets watchlist and latest FRED rates',
                       'quality': 'partial' if global_assets or rates else 'missing',
                       'stale': not macro_checked or now.timestamp() - macro_checked > 86400,
                       'missing_reason': None if global_assets or rates else 'macro cache unavailable'})
    domain_items = {'stocks_CN': [r for r in stocks if r['market'] == 'CN'],
                    'stocks_HK': [r for r in stocks if r['market'] == 'HK'],
                    'stocks_US': [r for r in stocks if r['market'] == 'US'],
                    'commodities': [r for r in stocks if r['market'] == 'CF'],
                    'crypto_spot': [r for r in crypto if r['market'] == 'spot'],
                    'crypto_futures': [r for r in crypto if r['market'] == 'futures'],
                    'crypto_onchain': [r for r in crypto if r['market'] == 'onchain'],
                    'macro': global_assets + rates}
    stale_ids = []
    partial_count = 0
    for health in all_health:
        items = domain_items.get(health['domain'], [])
        ids = [str(r.get('symbol')) for r in items if r.get('stale')]
        stale_ids.extend(f"{health['domain']}:{symbol}" for symbol in ids)
        partial_count += sum(r.get('quality') == 'partial' for r in items)
        health['collection_freshness'] = 'stale' if health.get('stale') else 'current'
        health['observation_freshness'] = 'stale' if ids else 'current' if items else 'unavailable'
        health['stale_item_count'] = len(ids)
        health['stale_item_ids'] = ids
        health['partial_item_count'] = sum(r.get('quality') == 'partial' for r in items)
        health['critical_data_available'] = bool(items)
        if ids:
            health['stale'] = True
            health['quality'] = 'partial'
    sessions = {market: max((r['session_date'] for r in stocks if r['market'] == market and r['session_date']), default=None)
                for market in ('CN', 'HK', 'US', 'CF')}
    month_end_morning = (days == 30 and (now + timedelta(days=1)).month != now.month
                         and now.astimezone(SHANGHAI).hour < 17)
    adjusted = qfq_enabled(root)
    return {'schema_version': '1.2', 'archive_date': now.date().isoformat(), 'snapshot_id': f'{days}d-{now.date().isoformat()}-{int(now.timestamp())}',
            'generated_at': now.isoformat(timespec='seconds'), 'timezone': 'Asia/Shanghai',
            'research_focus': build_focus(root, now),
            'quant_signals': quant_summary(root,now,days,compact=True),
            'market_extensions': build_extensions(root, crypto_db, now, days=days),
            'session_date': sessions,
            'data_asof': {h['domain']: h['data_asof'] for h in all_health},
            'period': 'weekly' if days == 7 else 'monthly',
            'run_kind': 'scheduled' if (now.weekday() == 6 if days == 7 else (now + timedelta(days=1)).month != now.month) else 'initial_preview',
            'publication_context': {
                'report_cutoff': now.isoformat(timespec='seconds'),
                'full_calendar_month_complete': False if month_end_morning else None,
                'month_end_morning_note': ('Month-end current day is not complete: CN/HK/CF exclude unfinished current-day bars; '
                                           'stocks use each market latest completed archived session, crypto uses actual sample time. '
                                           'This is a rolling 30-calendar-day report, not a full finished calendar month.')
                    if month_end_morning else None},
            'window_definition': {'stocks_and_commodities': f'{days} calendar days between archived closes; earlier baseline excluded if an observed market session was skipped; CF exchange session dates unverified',
                                  'crypto': f'{days}*24 rolling hours from each actual sample, baseline <=1h old',
                                  'global_assets': f'{days} calendar days in existing macro cache; exact baseline date unavailable'},
            'coverage': {'stocks': 'TrendDailyBar candidate archive, not full market',
                         'cex': 'Binance spot and perpetual each 24h quote-volume Top 150',
                         'onchain': 'discovered contracts with >=$50k liquidity and 24h volume; blocked excluded',
                         'macro': 'CF candidate bars and global-assets watchlist'},
            'markets': {'equities_and_commodities': stocks, 'crypto': crypto, 'global_assets': global_assets,
                        'macro_rates': rates},
            'source_health': all_health,
            'quality': 'partial', 'stale': bool(stale_ids) or any(x.get('stale') for x in all_health),
            'stale_item_count': len(stale_ids), 'stale_item_ids': stale_ids,
            'stale_domains': [h['domain'] for h in all_health if h.get('stale')],
            'partial_item_count': partial_count,
            'critical_data_available': bool(stocks and crypto),
            'missing_reason': 'not a full-market universe; adjustment status, some volume and macro-history fields unavailable',
            'limitations': [('Equities: QFQ returns and same-window percentile score. Close and turnover use original prices. '
                             'Exclude missing adjustment evidence. Funds and CF retain separate archive basis.' if adjusted else
                             'Trend score is existing rising-only /api/trend score; down rows retain null score'),
                            '30d rankings use full 30-calendar-day bar returns, never month-end single-day Top',
                            'ONCHAIN_TOKEN security pass is not a guarantee of sellability']}


def generate(root, crypto_db, output, days, now=None, scores=None):
    now = now or datetime.now(SHANGHAI)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError('generation time must be timezone-aware')
    subdir = 'weekly' if days == 7 else 'monthly' if days == 30 else None
    if not subdir:
        raise ValueError('days must be 7 or 30')
    archive = output / subdir / f'{now.date().isoformat()}.json'
    if archive.exists():
        data = archive.read_bytes()
        snapshot = json.loads(data)
    else:
        snapshot = build(root, crypto_db, days, now, scores)
        data = (json.dumps(snapshot, ensure_ascii=False, separators=(',', ':'), allow_nan=False) + '\n').encode()
        if len(data)>MAX_BYTES and snapshot.get('quant_signals'):
            from modules.quant.export import budget_reference
            snapshot['quant_signals']=budget_reference(snapshot['quant_signals'])
            data=(json.dumps(snapshot,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode()
        from agent_equity_context import pack
        data = pack(root, output, snapshot, days, MAX_BYTES)
        if len(data) > MAX_BYTES:
            raise ValueError(f'period snapshot exceeds {MAX_BYTES} bytes: {len(data)}')
        immutably_create(archive, data)
        data = archive.read_bytes()
    from agent_equity_context import linked_paths
    linked_paths(output, json.loads(data), days)
    return json.loads(data), len(data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument('--crypto-db', type=Path, default=Path('/root/alpha_news/data/crypto_trend.sqlite'))
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--days', type=int, choices=(7, 30), required=True)
    args = parser.parse_args()
    snapshot, size = generate(args.root, args.crypto_db, args.output, args.days)
    print(snapshot['snapshot_id'], size)


if __name__ == '__main__':
    main()
