"""Freeze a small, public-only Trend market snapshot from existing local archives.

No network calls, migrations, business API calls, or source-database writes.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sqlite3
import tempfile
from collections import Counter
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from agent_market_calendar import (SOURCES as MARKET_CALENDAR_SOURCES, closed_reason, last_session,
                                   archived_session, market_phase)
from modules.market_sessions import us_last_completed, us_is_session, us_close_at
from agent_research_focus import build_focus
from agent_market_extensions import build_extensions
from agent_security_identity import canonical_symbol, deduplicate, catalog_type
from agent_quote_metrics import matched_amount


SHANGHAI = ZoneInfo("Asia/Shanghai")
NEW_YORK = ZoneInfo("America/New_York")
# Includes legacy duplicate anomaly fields, source lineage and dated market context.
# Transport bound only; no source quality/readiness thresholds are relaxed.
MAX_BYTES = 500_000
CRYPTO_STALE_SECONDS = 900
ONCHAIN_MIN_LIQUIDITY = 50_000
ONCHAIN_MIN_VOLUME = 50_000
CURRENCY = {"CN": "CNY", "HK": "HKD", "US": "USD"}
LEVERAGED_TICKERS = {"SOXL", "SOXS", "TQQQ", "SQQQ", "SPXL", "SPXS", "NVDL", "NVDS",
                     "TSLL", "TSLS", "LABU", "LABD", "FNGU", "FNGD", "YINN", "YANG"}


def _nth_weekday(year, month, weekday, occurrence):
    first = date(year, month, 1)
    return first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (occurrence - 1))


def _last_weekday(year, month, weekday):
    first_next = date(year + (month == 12), month % 12 + 1, 1)
    last = first_next - timedelta(days=1)
    return last - timedelta(days=(last.weekday() - weekday) % 7)


def _observed_holiday(year, month, day):
    actual = date(year, month, day)
    return actual - timedelta(days=1) if actual.weekday() == 5 else actual + timedelta(days=1) if actual.weekday() == 6 else actual


def _us_h15_holidays(year):
    return {_observed_holiday(year, 1, 1), _nth_weekday(year, 1, 0, 3),
            _nth_weekday(year, 2, 0, 3), _last_weekday(year, 5, 0),
            _observed_holiday(year, 6, 19), _observed_holiday(year, 7, 4),
            _nth_weekday(year, 9, 0, 1), _nth_weekday(year, 10, 0, 2),
            _observed_holiday(year, 11, 11), _nth_weekday(year, 11, 3, 4),
            _observed_holiday(year, 12, 25), _observed_holiday(year + 1, 1, 1)}


def expected_h15_observation(now):
    """Latest US business date whose standard 16:15 ET H.15 release has passed."""
    ny = now.astimezone(NEW_YORK)
    candidate = ny.date() if (ny.hour, ny.minute) >= (16, 45) else ny.date() - timedelta(days=1)
    while candidate.weekday() >= 5 or candidate in _us_h15_holidays(candidate.year):
        candidate -= timedelta(days=1)
    return candidate


def macro_freshness(item_id, observed, checked, now, category='macro'):
    """Observation freshness is independent of how recently the collector ran."""
    if not observed:
        return 'missing', True, 'observation date unavailable', None
    try:
        observed_day = date.fromisoformat(str(observed)[:10])
    except ValueError:
        return 'missing', True, 'invalid observation date', None
    if observed_day > now.date():
        return 'error', True, 'observation date is in the future', None
    if category == 'macro' and item_id in {'DGS2', 'DGS10', 'DFII10', 'T10YIE'}:
        expected = expected_h15_observation(now)
        if observed_day < expected:
            return 'stale', True, f'H.15 expected observation {expected}; source still {observed_day}', expected.isoformat()
        return 'ok', False, None, expected.isoformat()
    if category == 'macro' and item_id == 'DTWEXBGS':
        # H.10 dollar-index publication cadence differs from H.15; do not
        # label the last business day as current without release-date evidence.
        if (now.date() - observed_day).days > 10:
            return 'stale', True, 'broad dollar index observation older than 10 calendar days', None
        return 'unknown', False, 'H.10 publication-date mapping not stored', None
    if category == 'macro' and item_id == 'DFEDTARU':
        return 'unknown', False, 'policy target changes on announcement, not each trading day', None
    if category == 'futures':
        try:
            stamp = datetime.fromisoformat(str(observed).replace('Z','+00:00'))
            if stamp.tzinfo is None:
                return 'missing', True, 'futures observation requires timezone and intraday time', None
            age = (now-stamp).total_seconds()
        except ValueError:
            return 'missing', True, 'invalid futures observation time', None
        if age < -300:
            return 'error', True, 'futures observation is in the future', None
        stale = age > 7200
        return ('stale', True, 'futures observation older than 2 hours; excluded from daily conclusions', now.date().isoformat()) if stale else ('ok', False, None, now.date().isoformat())
    if category == 'global_assets':
        expected = expected_h15_observation(now)
        return ('stale', True, f'last completed US session {expected} newer than quote', expected.isoformat()) if observed_day < expected else ('ok', False, None, expected.isoformat())
    return 'unknown', False, 'no confirmed publication policy', None


def classify_stock_asset(symbol, name, catalog_type=None, market=None):
    """Keep a visible ETF/leveraged-ETF distinction even if meta.asset says STOCK."""
    from modules.listed_instruments import resolve
    raw=str(symbol or '').strip().upper()
    if market is None:
        market='HK' if re.fullmatch(r'(?:(?:116|HK)\.)?[0-9]{1,5}',raw) else 'CN' if raw.isdigit() else 'US'
    verified = verified_hk_product(symbol) if market=='HK' else None
    if verified:
        return verified["asset_type"], verified["classification_source"]
    match=resolve(market,symbol,name)
    if match:
        return match['asset_type'],match['source']
    ticker = canonical_symbol(market,raw) if market=='US' else raw
    label = str(name or "")
    lower = label.lower()
    leverage = (ticker in LEVERAGED_TICKERS or bool(re.search(r"(?<!\d)[23](?:\.0)?\s*[xX倍]", label))
                or any(word in label for word in ("两倍", "三倍", "反向", "做空ETF"))
                or any(word in lower for word in ("leveraged", "inverse", "ultra bull", "ultra bear")))
    etf = (re.search(r"(?<![a-z])etf(?![a-z])",lower) or "交易型开放式" in label or ticker in LEVERAGED_TICKERS
           or str(catalog_type or "").upper() in {"ETF", "LEVERAGED_ETF"})
    if etf and leverage:
        return "LEVERAGED_ETF", "name_or_ticker_heuristic"
    if etf:
        return "ETF", "name_or_catalog"
    if str(catalog_type or "").upper() == "STOCK":
        return "STOCK", "meta.asset"
    return "UNKNOWN", "insufficient_asset_metadata"


def verified_hk_product(symbol):
    """Exchange-verified product identity; a counter is not an ordinary share.

    09747 is retained as a historical USD counter; HKEX terminated it in Sep 2026.
    The product facts are from HKEX IFP fund pages BWT200 and BVZ635.
    """
    counter = str(symbol or '').split('.')[-1].zfill(5)
    if counter == '07226':
        return dict(asset_type='LEVERAGED_ETF', product_type='LEVERAGED_LONG_ETF',
                    classification_source='HK 07226 TrendDailyBar: 南方两倍做多恒生科技 / 南方2倍做多恒科',
                    leverage_factor=2, underlying_symbol='HSTECH', underlying='Hang Seng TECH Index',
                    primary_counter=counter, trading_counter=counter, counter_status='unknown')
    inverse = {
        '07552': ('Hang Seng TECH Index', 'HSTECH',
                  'https://www.hkexnews.hk/listedco/listconews/sehk/2025/0829/2025082901858_c.pdf'),
        '07500': ('Hang Seng Index', 'HSI',
                  'https://www1.hkexnews.hk/listedco/listconews/sehk/2025/0430/2025043000857.pdf'),
    }
    if counter in inverse:
        name, underlying, source = inverse[counter]
        return dict(asset_type='LEVERAGED_ETF', product_type='INVERSE_ETF',
                    classification_source='HKEX issuer filing ' + source, leverage_factor=-2,
                    leverage_reset_period='daily', underlying=name, underlying_symbol=underlying,
                    currency='HKD', primary_counter=counter, trading_counter=counter,
                    counter_status='unknown', classification_verified_at='2026-10-25')
    products = {
        "07709": ("BWT200", "SK Hynix", "000660.KS", "HKD", "07709"),
        "07747": ("BVZ635", "Samsung Electronics", "005930.KS", "HKD", "07747"),
        "09747": ("BVZ635", "Samsung Electronics", "005930.KS", "USD", "07747"),
    }
    entry = products.get(str(symbol or "").split(".")[-1].zfill(5))
    if not entry:
        return None
    fund_id, underlying, underlying_symbol, currency, primary = entry
    return {"asset_type": "LEVERAGED_ETF", "classification_source":
            f"HKEX IFP https://ifp.hkex.com.hk/fund-repository/zh-HK/fund/{fund_id}",
            "leverage_factor": 2, "leverage_reset_period": "daily",
            "underlying": underlying, "underlying_symbol": underlying_symbol,
            "currency": currency, "product_id": fund_id,
            "primary_counter": primary, "trading_counter": str(symbol or "").split(".")[-1].zfill(5),
            "counter_status": "terminated_2026-09-18" if str(symbol or "").endswith("09747") else "unknown",
            "classification_verified_at": "2026-10-19"}


def number(value):
    try:
        parsed = float(value)
        return parsed if math.isfinite(parsed) else None
    except (TypeError, ValueError):
        return None


def epoch_iso(value):
    value = number(value)
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec="seconds") if value is not None else None


def utc_naive_iso(value):
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.isoformat(timespec="seconds")
    except ValueError:
        return None


def read_json(path, fallback):
    try:
        with path.open(encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return fallback


def readonly_db(path):
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    return db


def atomically_write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile("wb", dir=path.parent, prefix=".agent-", delete=False) as handle:
            temporary = handle.name
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if temporary and os.path.exists(temporary):
            os.unlink(temporary)


def immutably_create(path, data):
    """Publish a complete archive with an atomic no-replace hard link."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile("wb", dir=path.parent, prefix=".archive-", delete=False) as handle:
            temporary = handle.name
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            pass
    finally:
        if temporary and os.path.exists(temporary):
            os.unlink(temporary)


def qfq_enabled(root):
    from modules.monitor.adjusted_ranking import enabled
    return enabled(root)


def qfq_records(root, market, end, now):
    from modules.monitor.adjustment_sources import load
    return load(root, market, end, cutoff=now)


def qfq_closes(record, points):
    """Apply one session's verified factor history before testing large price changes."""
    from modules.monitor.adjusted_ranking import vector
    if not record:
        return {}, 'qfq_factor_unavailable'
    days, raw = zip(*points)
    adjusted = vector(record, days, raw)
    if not adjusted:
        return {}, 'qfq_window_unverified'
    if any(not .52 < b/a < 1.90 for a, b in zip(adjusted, adjusted[1:])):
        return {}, 'qfq_price_jump'
    return dict(zip(days, adjusted)), None


def _qfq_daily_returns(db, market, symbol, end, price, record, now):
    """Anchor to actual exchange sessions. US archive keys alone cannot date a close."""
    from modules.monitor.slow_trend import sessions
    result = dict.fromkeys(('1d', '3d', '7d'))
    if not record:
        return result
    dates = sessions(market, end, 8)
    if dates[-1] != end:
        return result
    rows = db.execute(
        'SELECT date,close,source,updated_at FROM trenddailybar WHERE market=? AND symbol=? '
        'AND date BETWEEN ? AND ? AND close>0',
        (market, symbol, str(dates[0]), str(end + timedelta(days=int(market == 'US')))))
    history = {end: price}
    for row in rows:
        stamp = _archive_checked_at(row['updated_at'])
        if not stamp or stamp > now:
            continue
        day = archived_session(market, row['date'], row['source'])
        if day not in dates[:-1]:
            continue
        value = number(row['close'])
        if day in history and value != history[day]:
            history[day] = None
        else:
            history[day] = value
    for count in (1, 3, 7):
        base = dates[-count-1]
        if not history.get(base):
            continue
        adjusted, reason = qfq_closes(record, ((d, history[d]) for d in dates[-count-1:] if d in history))
        if not reason:
            result[f'{count}d'] = round((adjusted[end] / adjusted[base] - 1) * 100, 3)
    return result


def bar_returns(db, market, symbol, latest_date, latest_close):
    """Compatibility only for archives created before the QFQ rollout."""
    rows = db.execute(
        "SELECT date, close FROM trenddailybar WHERE market=? AND symbol=? AND date<? "
        "AND close>0 ORDER BY date DESC LIMIT 50", (market, symbol, latest_date)
    ).fetchall()
    unique = []
    seen = set()
    for row in rows:
        if row["date"] not in seen:
            unique.append(row)
            seen.add(row["date"])
    result = {}
    for count, max_days, label in ((1, 4, "1d"), (3, 8, "3d"), (7, 16, "7d")):
        if len(unique) >= count:
            baseline = unique[count - 1]
            gap = (date.fromisoformat(latest_date) - date.fromisoformat(baseline["date"])).days
            previous = number(baseline["close"])
            result[label] = round((latest_close / previous - 1) * 100, 3) if previous and gap <= max_days else None
        else:
            result[label] = None
    return result


def stock_snapshot(root, now, *, include_legacy_lists=True):
    ledger = root / "data/ledger.db"
    activity = read_json(root / "data/market_activity_stock.json", [])
    activity = activity if isinstance(activity, list) else []
    markets, up, down, health, limitations = [], [], [], [], []
    if not ledger.exists():
        for market in CURRENCY:
            markets.append(dict(market=market, session_date=None, data_asof=None, source="Trade_db ledger.db",
                                quality="missing", stale=True, missing_reason="ledger.db unavailable",
                                turnover=None, turnover_currency=CURRENCY[market], breadth=None, major_index=None))
        return markets, up, down, health, ["股票日线数据库不可用"]
    catalog = {}
    meta = root / "data/meta.db"
    if meta.exists():
        with closing(readonly_db(meta)) as meta_db:
            for row in meta_db.execute("SELECT symbol,asset_type FROM asset"):
                catalog[str(row["symbol"])] = row["asset_type"]
    adjusted = qfq_enabled(root)
    with closing(readonly_db(ledger)) as db:
        for market in CURRENCY:
            closure = closed_reason(market, now.date()) if market in ('CN', 'HK') else None
            expected_day = last_session(market, now.date()) if market in ('CN', 'HK') else now.date()
            row = db.execute("SELECT MAX(date) AS day FROM trenddailybar WHERE market=? AND date<=?",
                             (market, expected_day.isoformat())).fetchone()
            source_date = row["day"] if row else None
            if not source_date:
                markets.append(dict(market=market, session_date=None, data_asof=None, source="TrendDailyBar",
                                    quality="missing", stale=True, missing_reason="no daily bars",
                                    turnover=None, turnover_currency=CURRENCY[market], breadth=None, major_index=None))
                continue
            bars = db.execute("SELECT symbol,name,close,amount,turnover_rate,source,catalyst_tags,updated_at "
                              "FROM trenddailybar WHERE market=? AND date=? AND close>0",
                              (market, source_date)).fetchall()
            archive_source_counts = dict(Counter(str(bar['source']) for bar in bars))
            preference = {"heatmap": 3, "daily_hot": 2, "trend_pool_refresh_eod": 1}
            latest = {}
            for bar in bars:
                key = str(bar["symbol"])
                if key not in latest or preference.get(bar["source"], 0) > preference.get(latest[key]["source"], 0):
                    latest[key] = bar
            rank_rows = db.execute("SELECT symbol,change_pct FROM dailyrank WHERE market=? AND date=? "
                                   "ORDER BY id DESC", (market, source_date)).fetchall()
            rank_change = {}
            for rank_row in rank_rows:
                rank_change.setdefault(str(rank_row["symbol"]), number(rank_row["change_pct"]))
            board = read_json(root / "data/tg_daily_boards" / f"{market}_{source_date}.json", {})
            board_items = board.get("items", []) if isinstance(board, dict) else []
            board_items = board_items if isinstance(board_items, list) else []
            board_by_symbol = {str(item.get("symbol")): item for item in board_items if isinstance(item, dict)}
            last_asof = max((utc_naive_iso(b["updated_at"]) for b in latest.values()), default=None)
            session = max(archived_session(market, source_date,b['source']) for b in latest.values()).isoformat()
            verified_us = read_json(root / f'data/agent_us_closes/{session}.json', {}) if market == 'US' else {}
            if verified_us.get('session_date') == session:
                observations = [r.get('observed_at') for r in verified_us.get('items',[]) if r.get('observed_at')]
                last_asof = max(observations,default=last_asof)
            old = session != str(us_last_completed(now)) if market == 'US' else (now.date() - date.fromisoformat(source_date)).days > 4
            activity_row = next((a for a in activity if a.get("market") == market and a.get("day") == source_date), None)
            markets.append(dict(market=market, session_date=session, archive_date=source_date,
                                market_status=market_phase(market, now),
                                market_status_basis='scheduled cash-equity session; not a live halt feed',
                                closure_reason=closure, calendar_source=MARKET_CALENDAR_SOURCES.get(market) if closure else None,
                                data_asof=last_asof, source="TrendDailyBar; TG daily board when present",
                                quality="partial", stale=old, missing_reason=None if latest else "no valid close",
                                turnover=number(activity_row.get("amount")) if activity_row else None,
                                turnover_currency=CURRENCY[market], breadth=None, major_index=None,
                                verified_close_session=verified_us.get('session_date') if market == 'US' else None,
                                verified_close_count=verified_us.get('verified_count') if market == 'US' else None,
                                candidate_universe=len(latest), archive_source_counts=archive_source_counts))
            health.append(dict(domain=f"stocks_{market}", session_date=session, data_asof=last_asof,
                               market_status=market_phase(market, now),
                               closure_reason=closure,
                               source="Trade_db ledger.db", quality="partial", stale=old,
                               missing_reason=None if latest else "no valid close"))
            if not include_legacy_lists:
                # The published anomaly scan has its own, independent universe. Avoid
                # recomputing unused returns and emitting limitations about a different list.
                continue
            candidates = []
            end = date.fromisoformat(session)
            factors = qfq_records(root, market, end, now) if adjusted else {}
            for symbol, bar in latest.items():
                price = number(bar["close"])
                if not price:
                    continue
                record = factors.get(amount_symbol(market, symbol))
                if adjusted:
                    stamp = _archive_checked_at(bar['updated_at'])
                    if not stamp or stamp > now or archived_session(market, source_date, bar['source']) != end:
                        continue
                    returns = _qfq_daily_returns(db, market, symbol, end, price, record, now)
                else:
                    returns = bar_returns(db, market, symbol, source_date, price)
                supplied = rank_change.get(symbol) is not None
                if supplied:
                    returns["1d"] = rank_change[symbol]
                board_item = board_by_symbol.get(symbol)
                if board_item and number(board_item.get("change_pct")) is not None:
                    supplied = True
                    returns["1d"] = number(board_item["change_pct"])
                asset_type, type_source = classify_stock_asset(symbol, bar["name"], catalog.get(symbol), market)
                if asset_type in ("ETF","LEVERAGED_ETF","PREFERRED","CLOSED_END_FUND"):
                    continue
                item = dict(market=market, symbol=symbol, name=str(bar["name"] or ""),
                            asset_type=asset_type, asset_type_source=type_source,
                            session_date=session, data_asof=utc_naive_iso(bar["updated_at"]),
                            price=price, price_type="close_or_archived_latest", currency=CURRENCY[market],
                            price_adjustment="unknown_from_existing_archive",
                            coverage_pool="TrendDailyBar candidates, not full market",
                            returns_pct=returns, amount=number(bar["amount"]) if (number(bar["amount"]) or 0) > 0 else None,
                            volume=None, turnover_rate=number(bar["turnover_rate"]) if (number(bar["turnover_rate"]) or 0) > 0 else None,
                            industry=(board_item or {}).get("industry_label") or None,
                            trend_score=number((board_item or {}).get("trend_score")),
                            catalyst_tags=(board_item or {}).get("catalyst_tags") or None,
                            source="TG daily selected board" if board_item else f"TrendDailyBar:{bar['source']}",
                            quality="partial", stale=old,
                            ranking_method="observed_return_not_volatility_standardized")
                if adjusted:
                    item.update(price_adjustment='provider_session_return' if supplied else 'qfq',
                                return_basis={k: ('provider_session_return' if supplied and k == '1d'
                                                else 'qfq' if v is not None else None) for k, v in returns.items()},
                                adjustment_source=record.get('source') if record else None)
                candidates.append((item, symbol in board_by_symbol))
            def primary_return(item):
                if adjusted:
                    return item['returns_pct']['1d']
                return next((item["returns_pct"][key] for key in ("1d", "3d", "7d")
                             if item["returns_pct"][key] is not None), None)
            positives = [(i, selected) for i, selected in candidates if primary_return(i) is not None and primary_return(i) > 0]
            negatives = [(i, selected) for i, selected in candidates if primary_return(i) is not None and primary_return(i) < 0]
            positives.sort(key=lambda pair: (pair[1], pair[0]["returns_pct"]["1d"] or 0,
                                             pair[0]["returns_pct"]["3d"] or 0), reverse=True)
            negatives.sort(key=lambda pair: primary_return(pair[0]))
            selected_up = [i for i, _ in positives[:10]]
            selected_down = [i for i, _ in negatives[:10]]
            if market == 'US':
                for row in selected_up + selected_down:
                    # Backfill dates are NY sessions. EOD archive keys are the following day.
                    row['session_date'] = archived_session('US', source_date, latest[row['symbol']]['source']).isoformat()
                _us_daily_amounts(root, selected_up + selected_down, latest, now)
            up.extend(selected_up)
            down.extend(selected_down)
            if not negatives:
                limitations.append(f"{market}: 当前趋势候选池无可验证负向区间收益，stocks_down 为空；并非全市场无下跌股票")
            if not board_items:
                limitations.append(f"{market}: {source_date} 无 TG 精选归档，正向候选来自趋势日线池")
    attach_industries(root,up+down,now)
    for m in ('CN','HK'):
        pending=[row for row in up+down if row['market']==m and row['amount'] is None]
        quotes=session_turnover(root,m,{r['session_date'] for r in pending},
                                {r['symbol'] for r in pending},now)
        for row in pending:
            hit=verified_turnover(quotes,amount_symbol(m,row['symbol']),row['session_date'],row['price'],now)
            if hit:
                row.update(amount=hit[0],amount_unit=CURRENCY[m],amount_source=hit[1],
                           amount_source_checked_at=hit[2],amount_observed_at=row['session_date'])
    return markets, up, down, health, limitations


def attach_industries(root,rows,now):
    """Use the same point-in-time evidence as the close board, without replacing existing tags."""
    if not (root/'data/slow_trend/research').is_dir():
        return
    from agent_equity_context import frozen
    from modules.ingestion import sector_overlay
    from modules.monitor.slow_trend import endpoint,canonical,equity
    for market in ('HK','US'):
        end=endpoint(market,now)
        targets=[row for row in rows if row.get('market')==market and row.get('session_date')==str(end)
                 and not row.get('industry') and not row.get('industries')
                 and row.get('asset_type') in ('STOCK','UNKNOWN') and not row.get('alias_conflict')]
        if not targets:
            continue
        try:
            book,_=frozen(root,market,end,now)
        except (ValueError,TypeError,OSError,KeyError,EOFError):
            continue
        if not book:
            continue
        labels=sector_overlay.read(root,market,end,now)
        labels.update(book['data'].get('sector_map',{}))
        for row in targets:
            code=canonical(str(row['symbol']),market)
            if code in labels and equity(code,row.get('name') or '',market):
                label,provider,stamp=labels[code]
                if 'industries' in row:
                    row['industries']=[label]
                else:
                    row['industry']=label
                row.update(industry_source=provider,industry_asof=stamp)


def amount_symbol(market, symbol):
    code = str(symbol).strip()
    if market == 'US':
        return canonical_symbol('US', code)
    return code.zfill(5) if market == 'HK' and code.isascii() and code.isdigit() else code


def session_turnover(root, market, days, symbols, now):
    """One read per market. Never trigger remote collection during export."""
    if not days or not symbols:
        return {}
    if market == 'US':
        from modules.ingestion.us_turnover import lookup
        try:
            sessions={date.fromisoformat(str(d)) for d in days}
            return lookup(root, sessions, {amount_symbol('US',s) for s in symbols}, cutoff=now)
        except (OSError, ValueError, sqlite3.Error):
            return {}
    if not (root / 'data/market_evidence/turnover.db').is_file():
        return {}
    from modules.ingestion.session_amounts import lookup
    return lookup(root, market, days, {amount_symbol(market, s) for s in symbols}, cutoff=now)


def verified_turnover(records, symbol, session, price, now):
    record = records.get((symbol, str(session)))
    if not record:
        return None
    from modules.ingestion.session_amounts import same_close, valid
    close, amount, source, checked = record
    if not valid(amount) or not same_close(close, price):
        return None
    try:
        stamp = datetime.fromisoformat(str(checked).replace('Z', '+00:00'))
    except ValueError:
        return None
    if stamp.tzinfo is None or stamp > now:
        return None
    return amount, source, checked


def us_amount_evidence(records, code, session, price, now):
    hit = verified_turnover(records, code, session, price, now)
    if hit and hit[1]:
        day = date.fromisoformat(str(session))
        if us_is_session(day) and datetime.fromisoformat(hit[2].replace('Z','+00:00')) >= us_close_at(day):
            return hit
    return None


def _archive_checked_at(value):
    try:
        stamp = datetime.fromisoformat(str(value).replace('Z','+00:00'))
        return stamp if stamp.tzinfo else stamp.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def us_archive_amount(bar, session, now):
    """Keep positive historical values without certifying a legacy price-times-volume estimate."""
    amount = number(bar['amount'])
    if not amount or amount < 0:
        return None, 'missing', 'no positive archive amount'
    stamp = _archive_checked_at(bar['updated_at'])
    if not stamp:
        return None, 'missing', 'archive amount timestamp unavailable'
    if stamp > now:
        return None, 'missing', 'archive amount checked after cutoff'
    day = date.fromisoformat(str(session))
    checked_close = (bar['source']=='agent_us_verified_close' and us_is_session(day)
                     and stamp >= us_close_at(day))
    status = 'observed' if checked_close else 'archive_unverified'
    return amount, status, None


def _us_price_timing_ok(row, bar, now):
    """A single EOD archive key can contain more than one NY session."""
    for checked in (bar['updated_at'], row.get('source_checked_at')):
        if checked:
            stamp = _archive_checked_at(checked)
            if not stamp or stamp > now:
                return False
    if row.get('observed_at'):
        try:
            quote = datetime.fromisoformat(str(row['observed_at']).replace('Z','+00:00'))
        except ValueError:
            return False
        if (quote.tzinfo is None or quote > now or
                quote.astimezone(NEW_YORK).date().isoformat() != row['session_date']):
            return False
    return True


def _us_daily_amounts(root, rows, bars, now):
    """Attach turnover after selection. Never use the TG quote, archive date or a different share class."""
    pending = []
    for row in rows:
        bar = bars[row['symbol']]
        amount, quality, reason = us_archive_amount(bar, row['session_date'], now)
        row.update(amount=amount, amount_unit='USD', amount_quality=quality, amount_missing_reason=reason,
                   amount_source='TrendDailyBar:'+str(bar['source']) if amount is not None else None,
                   amount_observed_at=row['session_date'] if amount is not None else None,
                   amount_source_checked_at=utc_naive_iso(bar['updated_at']) if amount is not None else None,
                   amount_basis=('archive value; cash basis unverified' if quality=='archive_unverified'
                                 else 'archived NY regular close' if amount is not None else None))
        if quality=='archive_unverified':
            if not row.get('alias_conflict') and _us_price_timing_ok(row,bar,now):
                pending.append(row)
        elif amount is None:
            if row.get('alias_conflict'):
                row['amount_missing_reason'] += '; conflicting alias observations'
            elif not _us_price_timing_ok(row,bar,now):
                row['amount_missing_reason'] += '; price session or cutoff conflict'
            else:
                pending.append(row)
    records = session_turnover(root,'US',{r['session_date'] for r in pending},{r['symbol'] for r in pending},now)
    for row in pending:
        day = row['session_date']
        code = amount_symbol('US', row['symbol'])
        evidence = us_amount_evidence(records,code,day,row['price'],now)
        if row['amount'] is not None:
            if evidence and math.isclose(row['amount'],evidence[0],rel_tol=0,abs_tol=.005):
                row.update(amount_quality='observed',amount_basis='archived amount matches verified USD close',
                           amount_verified_by=evidence[1],amount_verified_at=evidence[2])
            continue
        if evidence:
            amount, source, checked = evidence
            row.update(amount=amount, amount_quality='observed', amount_missing_reason=None,
                       amount_source=source, amount_source_checked_at=checked, amount_observed_at=day,
                       amount_basis='same NY session, ticker and close')
        else:
            row['amount_missing_reason'] += '; no matching US turnover through cutoff'


def stock_anomaly_snapshot(root, now):
    """Independent bidirectional 1d ranking over observed prices, not TG selection."""
    ledger = root / 'data/ledger.db'
    scan_dir = Path(os.getenv('AGENT_MARKET_SCAN_DIR') or root / 'data/agent_market_scan')
    scan = read_json(scan_dir / f'{now.date().isoformat()}.json', {})
    scanned = scan.get('markets', {}) if isinstance(scan, dict) else {}
    adjusted = qfq_enabled(root)
    up, down, relative_up, relative_down, coverage = [], [], [], [], []
    if not ledger.exists():
        return up, down, relative_up, relative_down, [dict(market=m, quality='missing',
            negative_coverage_status='insufficient', missing_reason='ledger.db unavailable') for m in CURRENCY]
    catalog = {}
    meta = root / 'data/meta.db'
    if meta.exists():
        with closing(readonly_db(meta)) as db:
            for row in db.execute('SELECT symbol,asset_type FROM asset'):
                catalog[str(row['symbol'])] = row['asset_type']
    with closing(readonly_db(ledger)) as db:
        for market in CURRENCY:
            closure = closed_reason(market, now.date()) if market in ('CN', 'HK') else None
            if closure:
                previous = last_session(market, now.date()).isoformat()
                latest_row = db.execute(
                    'SELECT MAX(updated_at) AS asof FROM trenddailybar WHERE market=? AND date=? AND close>0',
                    (market, previous)).fetchone()
                segment = scanned.get(market, {})
                coverage.append(dict(market=market, session_date=previous,
                                     market_status='closed', closure_reason=closure,
                                     calendar_source=MARKET_CALENDAR_SOURCES[market],
                                     data_asof=utc_naive_iso(latest_row['asof']) if latest_row else None,
                                     source_universe_count=segment.get('source_universe_count'),
                                     available_universe_count=0, eligible_universe_count=0,
                                     selected_count=0, positive_eligible_count=0,
                                     negative_eligible_count=0, flat_eligible_count=0,
                                     coverage_scope='market_closed_no_current_session',
                                     selection_version='agent_anomaly_v2_security_identity', coverage_ratio=None,
                                     excluded_reason_counts=segment.get('excluded_reason_counts') or {},
                                     source_contributions={},
                                     negative_coverage_status='market_closed',
                                     negative_coverage_reason='exchange-verified full-day closure',
                                     quality='partial', stale=False, missing_reason=None))
                continue
            archive = db.execute('SELECT MAX(date) AS day FROM trenddailybar WHERE market=?', (market,)).fetchone()['day']
            bars = db.execute('SELECT symbol,name,close,amount,turnover_rate,source,updated_at FROM trenddailybar '
                              'WHERE market=? AND date=? AND close>0', (market, archive)).fetchall() if archive else []
            by_symbol = {}
            preference = {'heatmap': 3, 'daily_hot': 2, 'trend_pool_refresh_eod': 1}
            for bar in bars:
                sym = str(bar['symbol'])
                if sym not in by_symbol or preference.get(bar['source'], 0) > preference.get(by_symbol[sym]['source'], 0):
                    by_symbol[sym] = bar
            excluded = {}
            available = len(by_symbol) if market == 'US' else 0
            rows = []
            if market in ('CN', 'HK'):
                segment = scanned.get(market, {})
                if segment.get('session_date') == now.date().isoformat():
                    rows = segment.get('items') or []
                    excluded.update(segment.get('excluded_reason_counts') or {})
                    source_count = segment.get('source_universe_count')
                else:
                    source_count = None
                    excluded['agent_scan_unavailable'] = 1
            else:
                source_date = date.fromisoformat(archive) if archive else None
                seed_cutoff = (source_date - timedelta(days=120)).isoformat() if source_date else None
                seeds = {str(r['symbol']) for r in db.execute(
                    'SELECT symbol FROM trendseedpool WHERE market=? AND date>=?', (market, seed_cutoff))} if seed_cutoff else set()
                source_count = len(seeds | set(by_symbol))
                inferred = max((archived_session(market,archive,b['source']) for b in by_symbol.values()),default=None)
                factors = qfq_records(root, market, inferred, now) if adjusted and inferred else {}
                verified_payload = read_json(root / f'data/agent_us_closes/{inferred}.json',{})
                verified_quotes = {r['symbol']:r for r in verified_payload.get('items',[])}
                for symbol, bar in by_symbol.items():
                    price = number(bar['close'])
                    verified_quote = verified_quotes.get(symbol) or {}
                    if adjusted:
                        stamp = _archive_checked_at(bar['updated_at'])
                        if (not stamp or stamp > now or inferred != us_last_completed(now)
                                or archived_session(market, archive, bar['source']) != inferred):
                            excluded['outside_session_or_cutoff'] = excluded.get('outside_session_or_cutoff', 0) + 1
                            continue
                        if verified_quote and (verified_payload.get('session_date') != str(inferred)
                                or verified_quote.get('session_date', str(inferred)) != str(inferred)
                                or number(verified_quote.get('change_pct')) is None
                                or not number(verified_quote.get('price'))
                                or not _us_price_timing_ok(dict(session_date=str(inferred),
                                     source_checked_at=verified_quote.get('collected_at'),
                                     observed_at=verified_quote.get('observed_at')), bar, now)):
                            verified_quote = {}
                    if verified_quote and price and abs(price-float(verified_quote['price'])) > max(.01,price*.00001):
                        excluded['verified_close_conflict'] = excluded.get('verified_close_conflict',0)+1
                        continue
                    basis = 'provider_session_return'
                    if verified_quote:
                        change = number(verified_quote.get('change_pct'))
                    elif adjusted:
                        basis = 'qfq'
                        record = factors.get(amount_symbol(market, symbol))
                        if not record:
                            excluded['qfq_factor_unavailable'] = excluded.get('qfq_factor_unavailable', 0) + 1
                            continue
                        change = _qfq_daily_returns(db, market, symbol, inferred, price, record, now)['1d']
                    else:
                        change = bar_returns(db, market, symbol, archive, price)['1d'] if price else None
                    if change is None:
                        excluded['insufficient_1d_history'] = excluded.get('insufficient_1d_history', 0) + 1
                        continue
                    rows.append(dict(symbol=symbol, name=bar['name'], price=price,
                                     change_pct=change, return_basis=basis, observed_at=verified_quote.get('observed_at'),
                                     source_checked_at=verified_quote.get('collected_at') or utc_naive_iso(bar['updated_at']),
                                     provider=f"TrendDailyBar:{bar['source']}", price_type='archived_latest'))
            amounts = session_turnover(root, market, [now.date()],
                                       {row.get('symbol') for row in rows}, now) if market in ('CN','HK') else {}
            items, contributions = [], {}
            for row in rows:
                symbol = str(row.get('symbol') or '')
                price, change = number(row.get('price')), number(row.get('change_pct'))
                if not symbol or not price or change is None:
                    excluded['invalid_ranking_input'] = excluded.get('invalid_ranking_input', 0) + 1
                    continue
                bar = by_symbol.get(symbol)
                resolved_type = catalog_type(market, symbol, catalog)
                asset_type, type_source = classify_stock_asset(symbol, row.get('name'), resolved_type, market)
                if resolved_type and resolved_type != catalog.get(symbol):
                    type_source += ':verified_us_symbol_alias'
                if asset_type in ('ETF', 'LEVERAGED_ETF','PREFERRED','CLOSED_END_FUND'):
                    excluded['non_stock_instrument'] = excluded.get('non_stock_instrument', 0) + 1
                    continue
                verified_product = verified_hk_product(symbol) if market=='HK' else None
                canonical = canonical_symbol(market, symbol)
                leverage = {'SOXL': 3, 'SOXS': -3, 'TQQQ': 3, 'SQQQ': -3,
                            'SPXL': 3, 'SPXS': -3}.get(canonical.upper())
                amount = number(bar['amount']) if bar else None
                amount = amount if amount is not None and amount > 0 else None
                source = row.get('provider') or 'unknown'
                contributions[source] = contributions.get(source, 0) + 1
                session = archived_session(market, archive,bar['source'] if bar else None).isoformat() if archive else None
                if market in ('CN', 'HK'):
                    session = scanned.get(market, {}).get('session_date')
                item = dict(market=market, symbol=symbol, raw_symbol=symbol,
                            canonical_symbol=canonical, asset_id=f'{market}:{symbol}', exchange=None,
                            name=str(row.get('name') or ''), asset_type=asset_type,
                            instrument_type=asset_type, asset_type_source=type_source,
                            leverage_factor=verified_product['leverage_factor'] if verified_product else leverage,
                            underlying_asset=verified_product['underlying_symbol'] if verified_product else None,
                            product_metadata=verified_product,
                            direction='up' if change > 0 else 'down' if change < 0 else 'flat',
                            change_pct=round(change, 3), returns_pct={'1d': round(change, 3)},
                            price=price, price_type=row.get('price_type') or 'unknown',
                            price_adjustment='unknown_from_existing_source', currency=CURRENCY[market],
                            amount=amount, amount_unit=CURRENCY[market],
                            turnover_rate=number(bar['turnover_rate']) if bar and (number(bar['turnover_rate']) or 0) > 0 else None,
                            volatility_zscore=None, zscore_missing_reason='20 comparable daily returns not verified',
                            trend_score=None, relative_strength_pct=None,
                            relative_strength_basis='same-market eligible candidate median; not an index',
                            session_date=session, archive_date=archive,
                            session_date_basis=('source-aware NYSE session: vendor history date or prior session of EOD ingestion date'
                                                if market == 'US' else 'validated current market quote scan'),
                            observed_at=row.get('observed_at'),
                            source_checked_at=row.get('source_checked_at'),
                            data_asof=row.get('observed_at') or row.get('source_checked_at'),
                            source=source, coverage_pool='independent Agent market scan',
                            ranking_method='observed_1d_return_not_zscore',
                            quality='partial', stale=False,
                            missing_reason='price adjustment or exact exchange not confirmed')
                if adjusted:
                    item.update(price_adjustment=row.get('return_basis', 'provider_session_return'),
                                missing_reason='exact exchange not confirmed')
                    if item['price_adjustment'] == 'qfq':
                        item['adjustment_source'] = factors[amount_symbol(market, symbol)]['source']
                if market in ('CN','HK'):
                    # Existing quote and dated archive have priority over the supplementary feed.
                    bar_stamp = utc_naive_iso(bar['updated_at']) if bar else None
                    quote_stamp = utc_naive_iso(row.get('amount_source_checked_at') or row.get('source_checked_at'))
                    if bar_stamp and datetime.fromisoformat(bar_stamp) > now:
                        bar = None
                    quote_row = (dict(row, amount=None, amount_missing_reason='amount_checked_after_cutoff')
                                 if quote_stamp and datetime.fromisoformat(quote_stamp) > now else row)
                    item.update(matched_amount(market,session,quote_row,bar,str(archive) if archive else None))
                    if bar and str(item.get('amount_source') or '').startswith('TrendDailyBar:'):
                        item['amount_source_checked_at'] = bar_stamp
                    if item['amount'] is None:
                        code = amount_symbol(market, symbol)
                        evidence = verified_turnover(amounts, code, session, price, now)
                        if evidence and (not row.get('observed_at') or str(row['observed_at'])[:10] == session):
                            amount, provider, checked = evidence
                            item.update(amount=amount, amount_quality='observed', amount_missing_reason=None,
                                        amount_source=provider, amount_observed_at=session,
                                        amount_source_checked_at=checked,
                                        amount_basis='same-session turnover matched by market, symbol and close')
                        elif (code, session) in amounts:
                            item['amount_missing_reason'] += '; turnover evidence failed price, date or cutoff check'
                    item['volume']=number(row.get('volume')) if (number(row.get('volume')) or 0)>0 else None
                    if (number(row.get('turnover_rate')) or 0)>0:item['turnover_rate']=number(row['turnover_rate'])
                items.append(item)
            raw_eligible_count = len(items)
            items = deduplicate(items)
            excluded['duplicate_security_alias'] = raw_eligible_count - len(items)
            sorted_returns = sorted(i['change_pct'] for i in items)
            median = sorted_returns[len(sorted_returns) // 2] if sorted_returns else None
            for item in items:
                item['relative_strength_pct'] = round(item['change_pct'] - median, 3) if median is not None else None
            positive = sorted((i for i in items if i['change_pct'] > 0), key=lambda i: (-i['change_pct'], i['canonical_symbol']))
            negative = sorted((i for i in items if i['change_pct'] < 0), key=lambda i: (i['change_pct'], i['canonical_symbol']))
            strong = sorted(items, key=lambda i: i['relative_strength_pct'], reverse=True)[:3]
            weak = sorted(items, key=lambda i: i['relative_strength_pct'])[:3]
            if market == 'US':
                selected = {r['symbol']:r for r in positive[:10]+negative[:10]+strong+weak}
                _us_daily_amounts(root, selected.values(), by_symbol, now)
            up.extend(positive[:10]); down.extend(negative[:10])
            relative_up.extend(strong)
            relative_down.extend(weak)
            if market != 'US':
                available = len(rows)
            eligible = len(items)
            ratio = round(available / source_count, 3) if source_count else None
            enough = bool(source_count and ratio is not None and ratio >= 0.5 and eligible >= 10
                          and (market != 'US' or inferred == us_last_completed(now)))
            coverage.append(dict(market=market, session_date=items[0]['session_date'] if items else
                                 archived_session(market, archive,next(iter(by_symbol.values()))['source']).isoformat() if market == 'US' and archive and by_symbol else None,
                                 market_status=market_phase(market, now),
                                 data_asof=max((i['data_asof'] for i in items if i['data_asof']), default=None),
                                 source_checked_at=max((i['source_checked_at'] for i in items if i.get('source_checked_at')), default=None),
                                 source_universe_count=source_count, available_universe_count=available,
                                 eligible_universe_count=eligible,
                                 selected_count=len(positive[:10]) + len(negative[:10]),
                                 positive_eligible_count=len(positive), negative_eligible_count=len(negative),
                                 flat_eligible_count=eligible - len(positive) - len(negative),
                                 coverage_scope='rolling_120d_TrendSeedPool_union_current_archived_bars',
                                 selection_version='agent_anomaly_v2_security_identity', coverage_ratio=ratio,
                                 excluded_reason_counts=excluded, source_contributions=contributions,
                                 negative_coverage_status=('insufficient' if not enough else
                                                           'none_observed' if not negative else 'complete'),
                                 negative_coverage_reason=(
                                     'independent scan coverage insufficient' if not enough else
                                     'no negative returns in eligible sample' if not negative else None),
                                 quality='partial' if enough else 'missing', stale=not enough,
                                 missing_reason=None if enough else 'independent scan incomplete or market session is not the latest completed session'))
    attach_industries(root,up+down+relative_up+relative_down,now)
    return up, down, relative_up, relative_down, coverage


def bar_return(db, item, window, fixed_hour=None):
    source = "dex:" + str(item.get("pair") or "") if item.get("market") == "onchain" else "binance"
    target = (fixed_hour if fixed_hour is not None else item["updated"]) - window
    baseline = db.execute("SELECT ts,price FROM bars WHERE id=? AND source=? AND ts<=? "
                          "ORDER BY ts DESC LIMIT 1", (item["id"], source, target)).fetchone()
    if not baseline or not number(baseline["price"]) or target - baseline["ts"] > 3700:
        return None
    current = number(item.get("price"))
    if fixed_hour is not None:
        current_row = db.execute("SELECT ts,price FROM bars WHERE id=? AND source=? AND ts<=? "
                                 "ORDER BY ts DESC LIMIT 1", (item["id"], source, fixed_hour)).fetchone()
        if not current_row or fixed_hour - current_row["ts"] > 3600:
            return None
        current = number(current_row["price"])
    return round((current / baseline["price"] - 1) * 100, 3) if current else None


def crypto_snapshot(db_path, now):
    result, health, limitations = [], [], []
    if not db_path.exists():
        return result, [dict(domain="crypto", session_date=now.date().isoformat(), data_asof=None,
                             source="alpha_news crypto_trend.sqlite", quality="missing", stale=True,
                             missing_reason="crypto database unavailable")], ["加密趋势数据库不可用"]
    with closing(readonly_db(db_path)) as db:
        for market in ("spot", "futures", "onchain"):
            hr = db.execute("SELECT updated,payload FROM health WHERE component=?", (market,)).fetchone()
            health_payload = json.loads(hr["payload"]) if hr else {}
            selected = set(health_payload.get("crypto_selected_symbols", health_payload.get("selected_symbols")) or []) if market != "onchain" else None
            age = now.timestamp() - hr["updated"] if hr and hr["updated"] else None
            stale = age is None or age > CRYPTO_STALE_SECONDS
            health.append(dict(domain=f"crypto_{market}", session_date=now.date().isoformat(),
                               data_asof=epoch_iso(hr["updated"]) if hr else None,
                               source="alpha_news crypto_trend.sqlite/health",
                               quality="partial" if market == "onchain" or health_payload.get("status") != "ok" else "ok",
                               stale=stale, missing_reason="health unavailable" if not hr else None,
                               coverage="discovered contracts" if market == "onchain" else "Binance 24h quote-volume Top 150",
                               universe_count=len(selected) if selected is not None else health_payload.get("count")))
            rows = db.execute("SELECT a.payload,s.payload AS security_payload FROM assets a "
                              "LEFT JOIN security s ON a.id=s.id WHERE a.market=?", (market,)).fetchall()
            candidates = []
            for row in rows:
                item = json.loads(row["payload"])
                if selected is not None and item.get("symbol") not in selected:
                    continue
                updated = number(item.get("updated"))
                if not updated or now.timestamp() - updated > CRYPTO_STALE_SECONDS:
                    continue
                if market == "onchain":
                    security = json.loads(row["security_payload"]) if row["security_payload"] else {}
                    status = security.get("status", "unknown")
                    if status == "blocked":
                        continue
                    if status == "pass" and (number(security.get("expires_at")) or 0) < now.timestamp():
                        status = "unknown"
                    if status == "pass" and security.get("pair") != item.get("pair"):
                        status = "unknown"
                    if (number(item.get("liquidity")) or 0) < ONCHAIN_MIN_LIQUIDITY or (number(item.get("volume_24h")) or 0) < ONCHAIN_MIN_VOLUME:
                        continue
                    fixed_hour = int(now.timestamp() // 3600) * 3600 - 3600
                    change = bar_return(db, item, 86400, fixed_hour)
                    window = "24h_fixed_complete_hour"
                else:
                    status = None
                    change = bar_return(db, item, 43200)
                    window = "12h_hourly_history"
                if change is None:
                    continue
                oi_change = None
                if market == "futures":
                    history = item.get("oi_history") or []
                    if history:
                        end = history[-1]
                        target = end.get("ts", 0) - 43200
                        bases = [v for v in history if target - 7300 <= v.get("ts", 0) <= target]
                        old = number(bases[-1].get("quantity")) if bases else None
                        new = number(end.get("quantity"))
                        if old and new is not None:
                            oi_change = round((new / old - 1) * 100, 3)
                candidates.append(dict(market=market, exchange="Binance" if market != "onchain" else None,
                                       asset_type={"spot": "SPOT", "futures": "PERPETUAL", "onchain": "ONCHAIN_TOKEN"}[market],
                                       chain=item.get("chain") if market == "onchain" else None,
                                       symbol=item.get("symbol"), contract_address=item.get("address") if market == "onchain" else None,
                                       direction="up" if change > 0 else "down" if change < 0 else "flat",
                                       change_pct=change, window=window, price=number(item.get("price")),
                                       volume_24h=number(item.get("volume_24h")),
                                       liquidity=number(item.get("liquidity")) if market == "onchain" else None,
                                       security_status=status, oi_quantity_change_pct=oi_change,
                                       funding_rate_percent=number(item.get("funding_rate_percent")) if market == "futures" else None,
                                       data_asof=epoch_iso(updated), session_date=now.date().isoformat(),
                                       source=item.get("price_source") or "alpha_news crypto trend worker",
                                       coverage_pool="discovered contracts" if market == "onchain" else "Binance 24h quote-volume Top 150",
                                       price_adjustment="not_applicable",
                                       quality="partial" if status in ("unknown", "review") else "ok", stale=False))
            ups = sorted((v for v in candidates if v["direction"] == "up"), key=lambda v: v["change_pct"], reverse=True)
            downs = sorted((v for v in candidates if v["direction"] == "down"), key=lambda v: v["change_pct"])
            result.extend(ups[:5] + downs[:5])
            if not candidates:
                limitations.append(f"{market}: 无满足历史基准和新鲜度的加密候选")
    return result, health, limitations


def macro_snapshot(root, now):
    payload = read_json(root / "data/macro_dashboard_snapshot.json", {})
    if not isinstance(payload, dict):
        payload = {}
    observations = []
    for category, ids in (("macro", {"DGS2", "DGS10", "DFII10", "DFEDTARU", "DTWEXBGS"}),
                          ("futures", {"CL", "OIL", "GC", "SI", "HG"}),
                          ("global_assets", {"SOX", "XBI", "IBB", "EEM", "VNM", "EWZ", "INDA", "EWJ", "KWEB", "XLE"})):
        for item in payload.get(category, []):
            if not isinstance(item, dict) or item.get("id") not in ids:
                continue
            asof = item.get("asof")
            checked = number(payload.get(category + '_checked_at'))
            item_checked = item.get('source_checked_at')
            if item_checked:
                try:
                    check_stamp = datetime.fromisoformat(str(item_checked).replace('Z','+00:00'))
                    checked = check_stamp.timestamp() if check_stamp.tzinfo else None
                except ValueError:
                    checked = None
            status, stale, reason, expected_day = macro_freshness(item.get('id'), asof, checked, now, category)
            ttl = 7200 if category == 'futures' else 86400
            collector_stale = checked is None or now.timestamp() - checked > ttl or checked > now.timestamp() + 300
            if collector_stale:
                stale = True
                reason = (reason + '; ' if reason else '') + 'source collector has not checked recently'
            quality = 'stale' if stale else 'partial' if status == 'unknown' else status
            daily_eligible = not stale and (category != 'futures' or str(asof)[:10] == now.astimezone(SHANGHAI).date().isoformat())
            observations.append(dict(category=category, id=item.get("id"), name=item.get("name"),
                                     value=number(item.get("value")), unit=item.get("unit"),
                                     change_pct=number(item.get("change_pct")) if daily_eligible else None,
                                     reported_change_pct=number(item.get('change_pct')),
                                     change_bp=round(100*number(item['change']),2) if daily_eligible
                                     and item.get('id') in {'DGS2','DGS10','DFII10'} and item.get('unit')=='%'
                                     and number(item.get('change')) is not None else None,
                                     eligible_for_daily_change=daily_eligible,
                                     daily_change_exclusion_reason=None if daily_eligible else reason or 'quote not observed on report local date',
                                     change_basis=item.get('change_basis'), observed_at=asof,
                                     data_asof=asof, session_date=str(asof)[:10] if asof else None,
                                     source_checked_at=epoch_iso(checked),
                                     expected_observation_date=expected_day,
                                     freshness_status=status, source=item.get("source"), quality=quality,
                                     source_url=item.get('url'),official_series=item.get('official_series'),
                                     raw_sha256=item.get('raw_sha256'),publisher_prepared_raw=item.get('publisher_prepared_raw'),
                                     stale=stale, stale_reason=reason if stale else None,
                                     missing_reason=reason if status in ('missing', 'unknown') else None))
    activity = payload.get("crypto_activity") or {}
    crypto_activity = {}
    for key in ("spot", "perp", "dex", "sentiment"):
        entry = activity.get(key) or {}
        crypto_activity[key] = dict(value=number(entry.get("value")),
                                    previous_24h=number(entry.get("previous_24h")),
                                    pairs=entry.get("pairs"), classification=entry.get("classification"),
                                    data_asof=epoch_iso(entry.get("checked_at")),
                                    source="Binance" if key in ("spot", "perp") else "DefiLlama" if key == "dex" else "Alternative.me",
                                    quality="ok" if entry.get("value") is not None else "missing",
                                    stale=not entry.get("checked_at") or now.timestamp() - entry["checked_at"] > 86400,
                                    missing_reason=None if entry.get("value") is not None else "not in macro cache")
    checked = epoch_iso(payload.get("refreshed_at"))
    cache_stale = not payload.get("refreshed_at") or now.timestamp() - payload["refreshed_at"] > 86400
    stale_count = sum(bool(row['stale']) for row in observations)
    activity_stale = any(row['stale'] for row in crypto_activity.values())
    health = dict(domain="macro", session_date=now.date().isoformat(), data_asof=checked,
                  source_checked_at=checked, source="Trade_db macro_dashboard_snapshot.json",
                  quality="stale" if cache_stale else "partial" if observations else "missing",
                  stale=cache_stale or bool(stale_count) or activity_stale,
                  collection_stale=cache_stale, observation_stale=bool(stale_count) or activity_stale,
                  stale_indicator_count=stale_count,
                  missing_reason="macro cache unavailable" if not observations else
                  f'{stale_count} macro observations stale' if stale_count else
                  'crypto activity observations stale or unavailable' if activity_stale else None)
    return observations, crypto_activity, health


def build_snapshot(root, crypto_db, now):
    adjusted = qfq_enabled(root)
    markets, _, _, stock_health, limitations = stock_snapshot(root, now, include_legacy_lists=not adjusted)
    context = read_json(root / 'data/agent_market_context' / f'{now.date().isoformat()}.json', {})
    for market in markets:
        segment = context.get('markets', {}).get(market['market'], {})
        if segment.get('session_date') == market.get('session_date'):
            from modules.ingestion.market_context import qualify_index_record
            indices = [qualify_index_record(row) for row in segment.get('indices') or []]
            market['major_indices'] = indices
            market['major_index'] = indices[0] if indices else None
            market['breadth'] = segment.get('breadth')
        else:
            market['index_breadth_missing_reason'] = 'dated independent market context unavailable or session mismatch'
    stocks_up, stocks_down, relative_up, relative_down, coverage = stock_anomaly_snapshot(root, now)
    coverage_by_market = {row['market']: row for row in coverage}
    for market in markets:
        row = coverage_by_market.get(market['market'], {})
        market.update({key: row.get(key) for key in (
            'source_universe_count', 'available_universe_count', 'eligible_universe_count',
            'selected_count', 'coverage_scope', 'coverage_ratio', 'excluded_reason_counts',
            'negative_coverage_status', 'selection_version')})
        market['candidate_universe_definition'] = (
            'last completed archived session; market closed today; not full market'
            if market.get('market_status') == 'closed' else
            'current-day valid TrendDailyBar symbols at generation time; not full market')
        market['observed_at'] = row.get('data_asof')
        market['source_checked_at'] = row.get('source_checked_at')
    trend_selected = []
    for market in markets:
        if market.get('market_status') == 'closed':
            limitations.append(f"{market['market']}: {now.date()} 交易所全天休市；最近完整交易日 "
                               f"{market['session_date']}；当日异动及 TG 精选不生成")
            continue
        board = read_json(root / 'data/tg_daily_boards' /
                          f"{market['market']}_{market.get('archive_date')}.json", {})
        for item in (board.get('items') or [])[:12] if isinstance(board, dict) else []:
            if not isinstance(item, dict):
                continue
            trend_selected.append(dict(market=market['market'], symbol=item.get('symbol'),
                                       name=item.get('name'), change_pct=number(item.get('change_pct')),
                                       trend_score=number(item.get('trend_score')),
                                       selection_source='TG daily selected board',
                                       session_date=market['session_date']))
            if adjusted:
                trend_selected[-1]['price_adjustment'] = 'provider_session_return'
            if item.get('strategy_version') in ('daily-7','daily-8'):
                trend_selected[-1].update({k:item.get(k) for k in (
                    'strategy_version','peer_sector','peer_count','peer_excess_pp','peer_missing_reason',
                    'relative_strength_pct','relative_strength_basis')})
    crypto, crypto_health, crypto_limits = crypto_snapshot(crypto_db, now)
    macro, crypto_activity, macro_health = macro_snapshot(root, now)
    limitations.extend(crypto_limits)
    if adjusted:
        limitations.append('股票 provider_session_return 采用供应商当日参考涨跌幅。历史收盘价计算收益使用同日核验前复权 qfq，缺因子不回退。成交额按原收盘价核验。')
    limitations.extend(["Trend Selection与独立Market Anomaly Scan分开；后者仅为可观测样本的真实1日涨跌幅，不是全市场或Z-score",
                        "加密 CEX 仅覆盖 Binance USDT 现货/永续按 24h 成交额各前 150；链上仅覆盖已发现合约，安全通过不保证可卖出",
                        "指数、独立全量供应商市场枚举广度、Trend候选池统计分开；广度不是交易所认证全市场统计，缺失或日期无法核验时保持null；美股采用上一已完成纽约交易日",
                        "跨市场因果归因与交易评级未实现"])
    anomaly_health = [dict(domain=f"agent_anomaly_{row['market']}", session_date=row['session_date'],
                           data_asof=row['data_asof'], quality=row['quality'], stale=row['stale'],
                           market_status=row.get('market_status', 'open'),
                           closure_reason=row.get('closure_reason'),
                           source='independent Agent market scan', missing_reason=row['missing_reason']) for row in coverage]
    context_health = []
    for market in markets:
        indices, breadth = market.get('major_indices') or [], market.get('breadth') or {}
        stale_context = not indices or any(i.get('stale') for i in indices) or breadth.get('stale', True)
        context_health.append(dict(domain='market_context_' + market['market'], session_date=market['session_date'],
                                   data_asof=context.get('generated_at'), source='Tencent indices; '+str(breadth.get('source') or 'breadth source unavailable'),
                                   breadth_source=breadth.get('source'),breadth_source_checked_at=breadth.get('source_checked_at') or breadth.get('collected_at'),
                                   quality='missing' if not indices else 'partial', stale=stale_context,
                                   missing_reason='one or more index/breadth sources absent or unverified' if stale_context else breadth.get('missing_reason')))
    all_health = stock_health + anomaly_health + crypto_health + [macro_health] + context_health
    from modules.quant.export import summary as quant_summary
    return dict(schema_version="1.3", archive_date=now.date().isoformat(), snapshot_id=f"{now.date().isoformat()}-{int(now.timestamp())}",
                generated_at=now.isoformat(timespec="seconds"), timezone="Asia/Shanghai",
                snapshot_generated_at=now.isoformat(timespec="seconds"),
                session_date={m['market']: m['session_date'] for m in markets},
                data_asof={h['domain']: h['data_asof'] for h in all_health},
                stale=any(h['stale'] for h in all_health) or any(o['stale'] for o in macro), quality="partial",
                missing_reason="some baseline/adjustment and source coverage fields incomplete; see per-record quality and limitations",
                overview=dict(markets=markets, macro=macro, crypto_activity=crypto_activity),
                trend_selected=trend_selected,
                research_focus=build_focus(root, now),
                quant_signals=quant_summary(root,now),
                market_extensions=build_extensions(root, crypto_db, now),
                market_anomalies=dict(stocks_up=stocks_up, stocks_down=stocks_down,
                                      relative_strong=relative_up, relative_weak=relative_down,
                                      coverage=coverage),
                anomalies=dict(stocks_up=stocks_up, stocks_down=stocks_down, crypto=crypto,
                               relative_strong=relative_up, relative_weak=relative_down,
                               cross_market=[]),
                source_health=all_health, limitations=limitations)


def ensure_daily_ready(snapshot, now, require_market_scan=True):
    """Refuse a weekday 'complete' publication when finished upstream sessions are absent."""
    if now.weekday() >= 5:
        raise ValueError("daily publication is for Monday-Friday only")
    today = now.date().isoformat()
    markets = {m["market"]: m for m in snapshot["overview"]["markets"]}
    if all(closed_reason(market, now.date()) for market in ('CN', 'HK')):
        raise ValueError('neither CN nor HK has a completed current-day session')
    for market in ("CN", "HK"):
        row = markets[market]
        closure = closed_reason(market, now.date())
        if closure:
            previous = last_session(market, now.date()).isoformat()
            if (row.get('market_status') != 'closed' or row.get('session_date') != previous
                    or not row.get('candidate_universe')):
                raise ValueError(f'{market} closed-market previous session unavailable')
            continue
        if row["session_date"] != today or not row.get("candidate_universe"):
            raise ValueError(f"{market} completed session not ready for {today}")
        if row.get("turnover") is None:
            raise ValueError(f"{market} current-day turnover archive not ready")
        asof = row.get("data_asof")
        if not asof or datetime.fromisoformat(asof).astimezone(SHANGHAI).hour < 16:
            raise ValueError(f"{market} current-day data has no post-close observation")
        counts = row.get('archive_source_counts')
        if require_market_scan and counts is not None and not counts.get('trend_pool_refresh_eod'):
            raise ValueError(f"{market} current-day trend pool refresh not ready")
    us = markets["US"]
    us_asof = us.get("data_asof")
    if not us_asof or not us.get("candidate_universe"):
        raise ValueError("US completed session unavailable")
    expected_us = str(us_last_completed(now))
    if us['session_date'] != expected_us:
        raise ValueError(f'US completed session not ready: expected {expected_us}, observed {us["session_date"]}')
    if require_market_scan and (us.get('verified_close_session') != expected_us or (us.get('verified_close_count') or 0) < 10):
        raise ValueError('US verified regular-close provenance not ready for ' + expected_us)
    health = {h["domain"]: h for h in snapshot["source_health"]}
    for domain in ("crypto_spot", "crypto_futures", "crypto_onchain", "macro"):
        source_stale = (health[domain].get('collection_stale', health[domain]['stale'])
                        if domain == 'macro' else health[domain]['stale'])
        if source_stale or health[domain]["quality"] == "missing":
            raise ValueError(f"{domain} source not ready")
    if require_market_scan:
        for market in ('CN', 'HK', 'US'):
            row = next((r for r in snapshot.get('market_anomalies', {}).get('coverage', [])
                        if r.get('market') == market), None)
            closure = closed_reason(market, now.date()) if market in ('CN', 'HK') else None
            if closure:
                if (not row or row.get('negative_coverage_status') != 'market_closed'
                        or row.get('session_date') != last_session(market, now.date()).isoformat()):
                    raise ValueError(f'{market} closed-market anomaly status invalid')
                continue
            if not row or row['negative_coverage_status'] == 'insufficient':
                raise ValueError(f'{market} independent anomaly scan coverage insufficient')


def generate(root, crypto_db, output, now=None, require_daily_ready=False):
    from agent_snapshot_health import audit, write_health
    now = now or datetime.now(SHANGHAI)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("generation time must be timezone-aware")
    archive = output / "history" / f"{now.date().isoformat()}.json"
    if archive.exists():
        data = archive.read_bytes()
        existing = json.loads(data)
        if require_daily_ready:
            ensure_daily_ready(existing, now)
            failures = audit(existing, output, now)['failures']
            if failures:
                raise ValueError(f'existing archive failed Agent quality audit: {list(dict.fromkeys(failures))[:3]}')
        if len(data) > MAX_BYTES:
            raise ValueError(f"existing archive exceeds {MAX_BYTES} bytes")
    else:
        snapshot = build_snapshot(root, crypto_db, now)
        if require_daily_ready:
            ensure_daily_ready(snapshot, now)
            failures = audit(snapshot, output, now)['failures']
            if failures:
                raise ValueError(f'Agent quality audit failed: {list(dict.fromkeys(failures))[:3]}')
        data = (json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
        if len(data)>MAX_BYTES and snapshot.get('quant_signals'):
            from modules.quant.export import budget_reference
            snapshot['quant_signals']=budget_reference(snapshot['quant_signals'])
            data=(json.dumps(snapshot,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode()
        if not snapshot["overview"]["macro"] and not any(x["candidate_universe"] for x in snapshot["overview"]["markets"]):
            raise ValueError("no usable market data; latest not updated")
        from agent_equity_context import pack
        data = pack(root, output, snapshot, 1, MAX_BYTES)
        if len(data) > MAX_BYTES:
            raise ValueError(f"snapshot exceeds {MAX_BYTES} bytes")
        immutably_create(archive, data)
        data = archive.read_bytes()
        json.loads(data)
    from agent_equity_context import linked_paths
    linked_paths(output, json.loads(data), 1)
    write_health(json.loads(data), output, now)
    atomically_write(output / "latest.json", data)
    return json.loads(data), len(data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--crypto-db", type=Path, default=Path("/root/alpha_news/data/crypto_trend.sqlite"))
    parser.add_argument("--output", type=Path, required=True, help="directory containing latest.json and history/")
    args = parser.parse_args()
    snapshot, size = generate(args.root, args.crypto_db, args.output)
    print(f"{snapshot['snapshot_id']} {size} bytes -> {args.output}")


if __name__ == "__main__":
    main()
