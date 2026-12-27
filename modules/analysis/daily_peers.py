"""Daily stock shortlist. Compare same-session peers before any winners-only filter."""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, time, timedelta, timezone
import logging
import math
import os
from pathlib import Path
import re
import sqlite3
from zoneinfo import ZoneInfo

from modules.analysis.market_relative_strength import FALLBACK_AMOUNT, FALLBACK_MIN_ROWS, asof_close, qualifies
from modules.listed_instruments import resolve
from modules.market_sessions import archive_trading_day, HK_HALF_DAYS, us_ticker
from modules.monitor.equity_signals import leave_out

ROOT = Path(__file__).resolve().parents[2]
BJT = ZoneInfo("Asia/Shanghai")
VERSION = "daily-7"
MIN_OTHER_PEERS = 5


def quota(market):
    default = {"CN": 12, "HK": 7, "US": 10}[market]
    try:
        n = int(os.getenv(f"HEATMAP_TREND_{market}_TOP_N", default))
        return n if n > 0 else default
    except ValueError:
        return default


def labels_for(market, session, root=ROOT):
    """Only use already checked local catalogues. No issuer/network calls on this path."""
    from modules.ingestion.listed_sectors import _local_metadata
    from modules.ingestion.sector_sources import catalog
    from modules.ingestion.sector_overlay import REVIEW, read

    if market == "CN":
        return _local_metadata(root / "data/meta.db", market, session)[0]
    conflicts = set()
    labels = catalog(market, session, root / "data/slow_trend", conflicts=conflicts,
                     include_primary=True, cache_only=True)
    labels = read(root, market, session) | labels
    return {s: v for s, v in labels.items()
            if s not in conflicts and not (market == "US" and s in REVIEW)}


def finite(value, default=None):
    try:
        n = float(value)
        return n if math.isfinite(n) else default
    except (TypeError, ValueError):
        return default


def closed_frame(frame, market, session, checked):
    """Exclude stale timestamps, duplicate aliases and same-tick conflicts before benchmarking."""
    latest = {}
    for idx, row in enumerate(frame.to_dict("records")):
        if row.get("行情来源") not in {"Tencent", "Sina"}:
            continue
        if market == "US" and row.get("行情来源") == "Sina":
            # Bulk Sina US amounts are price times volume; never present them as USD turnover.
            continue
        stamp = asof_close(market, session, row.get("行情时间"), checked)
        if stamp is None:
            continue
        raw = str(row.get("代码", "")).strip()
        key = identity(market, raw)
        if not key:
            continue
        values = tuple(finite(row.get(k)) for k in ("最新价", "涨跌幅", "成交额"))
        if None in values or values[0] <= 0 or values[2] <= 0:
            continue
        old = latest.get(key)
        if old and stamp < old[0]:
            continue
        if old and stamp == old[0]:
            if old[1] != values:
                latest[key] = (stamp, None, "", None)
                continue
            if raw >= old[2]:
                continue
        latest[key] = (stamp, values, raw, idx)
    return frame.iloc[[idx for _, _, _, idx in latest.values() if idx is not None]].copy()


def hkex_evidence(root, session, prices, checked, *, allow_fetch=True):
    """Only official same-day HKD closes. Never turn an intraday tick into an EOD timestamp."""
    from modules.ingestion import hk_turnover, session_amounts

    close = datetime.combine(session, time(12 if session in HK_HALF_DAYS else 16, 10), BJT)
    if not prices or checked.tzinfo is None or checked < close or not archive_trading_day("HK", session):
        return {}
    prices = {s: p for s, p in prices.items() if re.fullmatch("[0-9]{5}", s) and session_amounts.valid(p)}
    cached = session_amounts.lookup(root, "HK", {session}, set(prices), cutoff=checked)
    evidence = {}
    for (symbol, day), (price, amount, source, stamp) in cached.items():
        try:
            seen = datetime.fromisoformat(stamp)
        except (TypeError, ValueError):
            continue
        if (day == str(session) and source == hk_turnover.SOURCE and seen.tzinfo is not None
                and close <= seen <= checked and session_amounts.same_close(price, prices.get(symbol))
                and session_amounts.valid(amount)):
            evidence[symbol] = (price, amount, source, stamp)
    if not allow_fetch or len(evidence) == len(prices):
        return evidence
    try:
        if session in session_amounts.complete_days(root, "HK"):
            return evidence
    except sqlite3.Error:
        logging.getLogger(__name__).warning("HKEX cache unavailable, trying official report")
    # A single bounded request; hk_turnover.parse verifies the embedded date, header,
    # trading currency, unique exchange code and complete quotation section.
    rows = hk_turnover.fetch(session)
    stamp = datetime.now(timezone.utc).isoformat()
    for symbol, (price, amount) in rows.items():
        if (session_amounts.same_close(price, prices.get(symbol)) and session_amounts.valid(amount)
                and symbol not in evidence):
            evidence[symbol] = (price, amount, hk_turnover.SOURCE, stamp)
    return evidence


def _hk_boundary(frame, closed, session, checked, root):
    """HK quote screens can stop exactly one second before the regular or half-day close."""
    import pandas as pd

    boundary = datetime.combine(session, time(12 if session in HK_HALF_DAYS else 16), BJT)
    if checked < boundary + timedelta(minutes=10):
        return closed
    missing = {}
    conflicts = {identity("HK", str(s)) for s in closed.get("代码", ())}
    for row in frame.to_dict("records"):
        raw = str(row.get("代码", "")).strip()
        sym = identity("HK", raw)
        if row.get("行情来源") != "Tencent" or not re.fullmatch("[0-9]{5}", sym):
            continue
        try:
            stamp = datetime.fromisoformat(str(row["行情时间"]).replace("/", "-"))
            stamp = stamp.astimezone(BJT) if stamp.tzinfo else stamp.replace(tzinfo=BJT)
        except (TypeError, ValueError, KeyError):
            continue
        if stamp >= boundary:
            conflicts.add(sym)
        if stamp != boundary - timedelta(seconds=1):
            continue
        price, change = finite(row.get("最新价")), finite(row.get("涨跌幅"))
        if not price or price <= 0 or change is None or sym in missing:
            conflicts.add(sym)
            continue
        missing[sym] = row
    prices = {s: finite(r["最新价"]) for s, r in missing.items() if s not in conflicts}
    if not prices:
        return closed
    verified = hkex_evidence(root, session, prices, checked)
    additions = []
    for sym, (_, amount, source, stamp) in verified.items():
        row = missing[sym]
        row.update({"成交额":amount, "收盘核验来源":source, "收盘核验时间":stamp,
                    "换手率":None, "成交量":None})
        additions.append(row)
    logging.getLogger(__name__).info("HK %s boundary quotes %d verified via HKEX %d",
                                     session, len(prices), len(additions))
    if not additions:
        return closed
    return pd.concat([closed, pd.DataFrame(additions)], ignore_index=True)


def prepare_frame(frame, market, session, fetch, now=None, *, root=ROOT):
    """A secondary undated screen may supply identities only, never trade-date evidence."""
    import pandas as pd
    now = now or (lambda: datetime.now(timezone.utc))
    closed = closed_frame(frame, market, session, now())
    accepted = {identity(market, str(s)) for s in closed.get("代码", ())}
    missing = set()
    for row in frame.to_dict("records"):
        raw = str(row.get("代码", "")).strip()
        if raw and row.get("行情来源") != "Tencent" and identity(market, raw) not in accepted:
            missing.add(raw)
    if not missing:
        return _hk_boundary(frame, closed, session, now(), root) if market == "HK" else closed
    # Existing bulk Tencent fallback already handles network errors. Do not
    # requery its stale or conflicting rows, or issue per-symbol requests.
    quotes = fetch(sorted(missing), market)
    recovered = pd.DataFrame([
        {"代码": symbol, "名称": q.get("name") or symbol, "最新价": q.get("price"),
         "涨跌幅": q.get("pct_chg"), "成交额": q.get("amount"), "成交量": q.get("volume"),
         "开盘": q.get("open"), "最高": q.get("high"), "换手率": q.get("turnover_rate"),
         "行情来源": q.get("provider"), "行情时间": q.get("timestamp"), "行情市值": q.get("market_cap")}
        for symbol, q in quotes.items() if symbol in missing
    ])
    if not recovered.empty:
        closed = closed_frame(pd.concat([closed, recovered], ignore_index=True), market, session, now())
    if market == "HK":
        return _hk_boundary(pd.concat([frame, recovered], ignore_index=True), closed, session, now(), root)
    return closed


def identity(market, raw):
    if market == "US":
        return us_ticker(raw)
    return raw.zfill(5) if market == "HK" and raw.isdigit() else raw


def check_coverage(frame, market, session):
    """Do not freeze a thin, stale or suspended feed as a valid empty ranking."""
    n = sum(1 for r in frame.to_dict("records")
            if finite(r.get("成交额"), 0.) >= FALLBACK_AMOUNT[market]
            and not resolve(market, r.get("代码"), r.get("名称")))
    if n < FALLBACK_MIN_ROWS[market]:
        raise RuntimeError(f"{market} insufficient same-session quotes for {session}: "
                           f"{n} < {FALLBACK_MIN_ROWS[market]}")
    return n


def fit_message(lines, limit=3800):
    """Bound optional descriptions, keeping each representative and the original order."""
    def length(text):
        return len(text.encode("utf-16-le")) // 2
    message = "\n".join(lines)
    if length(message) <= limit:
        return message
    order = sorted(range(len(lines)), key=lambda i: -length(lines[i]))
    for marker in ("  催化:[", "  行业:[", "🧭 市场简析:"):
        for i in order:
            if marker in lines[i]:
                lines[i] = lines[i].split(marker, 1)[0]
                message = "\n".join(lines)
                if length(message) <= limit:
                    return message
    raise ValueError("Daily board without optional details exceeds Telegram budget")


def _cn_scale(sym):
    return 0.5 if sym.startswith(("30", "688")) else 1 / 3 if sym.startswith(("8", "4", "92")) else 1.


def candidates(frame, market, labels, benchmark, floor, cn_limits):
    """Rank on excess returns only. Retain original positive/absolute and liquidity gates."""
    members = defaultdict(list)
    rows = []
    for row in frame.to_dict("records"):
        raw = str(row.get("代码", "")).strip()
        sym = identity(market, raw)
        name = str(row.get("名称") or row.get("中文名称") or sym)
        price, ret, amount = (finite(row.get(k)) for k in ("最新价", "涨跌幅", "成交额"))
        if (not sym or not price or price <= 0 or ret is None or not amount
                or amount < FALLBACK_AMOUNT[market] or resolve(market, sym, name)):
            continue
        if market == "US" and re.search(
            r"\b(?:warrant[s]?|rights|wt|rts|units?|leveraged|inverse|ETN|[23]x)\b|"
            r"Direxion|ProShares|GraniteShares|T-Rex|做多|做空|杠杆", name, re.I
        ):
            continue
        label = labels.get(sym)
        sector = label[0] if label else None
        if sector:
            members[sector].append(ret)
        if amount < floor or ret <= 0:
            continue
        if benchmark is not None and not qualifies(market, sym, ret, benchmark):
            continue
        if benchmark is None and market != "CN" and ret < 5:
            continue
        cap = max(0., finite(row.get("行情市值"), 0.))
        item = dict(market=market, symbol=raw, canonical_symbol=sym, name=name, price=price,
                    pct_chg=ret, amount=amount, turnover=finite(row.get("换手率"), 0.),
                    quote_observed_at=str(row.get("行情时间") or "") or None,
                    amount_source=(row.get("收盘核验来源") if isinstance(row.get("收盘核验来源"), str)
                                   else row.get("行情来源")),
                    close_verified_at=(row.get("收盘核验时间") if isinstance(row.get("收盘核验时间"), str) else None),
                    peer_sector=sector, peer_sector_source=label[1] if label else None,
                    peer_sector_asof=label[2] if label else None, return_pct=ret)
        if market == "CN":
            item.update(total_mv_100m=cap / 1e8)
        elif market == "HK":
            item.update(market_cap_100m_hkd=cap / 1e8)
        else:
            item.update(market_cap_musd=cap / 1e6, market_cap_100m_usd=cap / 1e8)
        rows.append(item)

    if benchmark is None and market == "CN":
        def above(r, limits):
            sym = r["canonical_symbol"]
            index = 1 if sym.startswith(("30", "688")) else 2 if sym.startswith(("8", "4", "92")) else 0
            return r["pct_chg"] >= limits[index]
        rows = ([r for r in rows if above(r, cn_limits[0])]
                or [r for r in rows if above(r, cn_limits[1])])

    for values in members.values():
        values.sort()
    for r in rows:
        ret, sector = r["pct_chg"], r["peer_sector"]
        group = members.get(sector, ())
        count = max(0, len(group) - 1)
        peer = leave_out(group, ret) if count >= MIN_OTHER_PEERS else None
        excess = ret - peer if peer is not None else None
        market_excess = ret - benchmark if benchmark is not None else None
        strength = market_excess if market_excess is not None else ret
        if excess is not None:
            strength = (strength + excess) / 2
        scale = _cn_scale(r["canonical_symbol"]) if market == "CN" else 1.
        r.update(peer_count=count, peer_excess_pp=round(excess, 4) if excess is not None else None,
                 peer_median_pct=round(peer, 4) if peer is not None else None,
                 peer_missing_reason=None if peer is not None else (
                     "insufficient_other_peers" if sector else "sector_unavailable"),
                 relative_strength_pct=round(market_excess, 4) if market_excess is not None else None,
                 trend_score=round(strength * scale, 4))
    return sorted(rows, key=order)


def order(row):
    return -row["trend_score"], -row["pct_chg"], row["canonical_symbol"]


def select(rows, market, limit, calculator):
    """Preserve existing size quotas. Only replace near-ties in the same size bucket."""
    ranked = sorted(rows, key=order)
    chosen = calculator._select_with_quota(ranked, market, topn_override=limit)
    counts = Counter(r["peer_sector"] for r in chosen if r["peer_sector"])
    chosen_ids = {r["canonical_symbol"] for r in chosen}
    for i in reversed(range(len(chosen))):
        current = chosen[i]
        sector = current["peer_sector"]
        if not sector or counts[sector] <= 2:
            continue
        bucket = calculator._cap_bucket(current)
        for alt in ranked:
            if alt["trend_score"] < current["trend_score"] * .90:
                break
            if (alt["canonical_symbol"] not in chosen_ids and alt["peer_sector"]
                    and not counts[alt["peer_sector"]] and calculator._cap_bucket(alt) == bucket):
                chosen[i] = alt
                counts[sector] -= 1
                counts[alt["peer_sector"]] += 1
                chosen_ids.add(alt["canonical_symbol"])
                break
    return sorted(chosen, key=order)


def display_items(stocks, market, session, benchmark, previous=None):
    """Freeze what is shown. Write explicit nulls for missing comparisons."""
    previous = previous or {}
    cap_field = {"CN": "total_mv_100m", "HK": "market_cap_100m_hkd", "US": "market_cap_100m_usd"}[market]
    items = []
    for rank, row in enumerate(stocks, 1):
        catalyst = row.get("reason") or " | ".join(
            x for x in (row.get("catalyst_tags"), row.get("pattern_tag")) if x)
        items.append(dict(rank=rank, strategy_version=VERSION, symbol=row["canonical_symbol"],
                          raw_symbol=row["symbol"], name=row["name"], close=row["price"],
                          change_pct=row["pct_chg"], amount=row["amount"], market_cap=row[cap_field],
                          industry_label=row.get("industry_label") or row.get("peer_sector") or "",
                          catalyst_tags=catalyst, trend_score=row["trend_score"], return_score=row["pct_chg"],
                          signal_strength=row.get("signal_strength"), mcap_mult=1.,
                          price_date=str(session), session_date=str(session),
                          days_on_list=1 + previous.get(row["canonical_symbol"], 0),
                          relative_strength_basis=benchmark["basis"] if benchmark else None,
                          **{k: row[k] for k in ("quote_observed_at", "amount_source", "close_verified_at",
                              "peer_sector", "peer_sector_source", "peer_sector_asof",
                              "peer_median_pct", "peer_count", "peer_excess_pp", "peer_missing_reason",
                              "relative_strength_pct")}))
    return items
