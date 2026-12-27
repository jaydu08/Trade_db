"""Scheduled, bounded adjusted-price evidence. Never a price or ranking input."""
from bisect import bisect_right
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
import gzip
import json
import math
import os
from pathlib import Path
import re
import time
import zlib
from zoneinfo import ZoneInfo

import requests

from modules.market_sessions import HK_HALF_DAYS, us_is_session, us_last_completed
from scripts.agent_market_calendar import closed_reason, last_session

SOURCES = {'CN': 'Tencent qfqday', 'HK': 'Tencent day + Sina HK qfq',
           'US': 'Tencent day + Sina US qfq'}
SYMBOL = {'CN': r'[03689]\d{5}', 'HK': r'\d{5}', 'US': r'[A-Z]{1,5}(?:\.[AB])?'}
TENCENT = 'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get'
SINA = 'https://finance.sina.com.cn/'
INVALID = (ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError)


class Invalid(ValueError):
    """Only fixed, non-sensitive reason codes may reach the public snapshot."""


class Limited(Exception):
    pass


def _current(m, now):
    if m == 'US':
        return us_last_completed(now)
    ts = now.astimezone(ZoneInfo('Asia/Shanghai'))
    close = 900 if m == 'CN' else (730 if ts.date() in HK_HALF_DAYS else 970)
    return last_session(m, ts.date() - timedelta(days=int(ts.hour*60+ts.minute < close)))


@lru_cache(maxsize=12)
def _days(m, end):
    """Use the shared verified 2026/27 calendars, plus Dec 2025 for the first baselines."""
    d, out = end, []
    while len(out) < 251 and d >= date(2025, 12, 1):
        if d.year == 2025:
            trading = d.weekday() < 5 and d.day not in {'US': (25,), 'HK': (25,26), 'CN': ()}[m]
        elif m == 'US':
            trading = us_is_session(d)
        elif d.year in (2026, 2027):
            trading = not closed_reason(m, d)
        else:
            return ()
        if trading:
            out.append(d)
        d -= timedelta(days=1)
    return tuple(reversed(out)) if out and out[0] == end else ()


def _number(v):
    if isinstance(v, bool) or not math.isfinite(float(v)) or float(v) <= 0:
        raise Invalid('invalid_bar')
    return float(v)


def _matches(a, b):
    return math.isclose(_number(a), _number(b), rel_tol=.0001, abs_tol=.0011)


def _factors(m, symbol, raw, end):
    # Parse literal JSON only. Provider scripts and trailing signatures are not executed.
    var = 'hk'+symbol+'qfq' if m == 'HK' else symbol.replace('.', '$')+'_qfq'
    prefix, _, payload = raw.partition('=')
    if prefix.strip() != 'var '+var:
        raise Invalid('factor_identity')
    body = json.JSONDecoder().raw_decode(payload.lstrip())[0]
    factors = {}
    for entry in body['data']:
        d = date.fromisoformat(entry['d'])
        if d in factors or d > end:
            raise Invalid('factor_date')
        cash = float(entry['c']) if m == 'US' else 0.
        if not math.isfinite(cash):
            raise Invalid('factor_cash')
        factors[d] = (_number(entry['f']), cash)
    dates = sorted(factors)
    if not dates or len(dates) != body['total'] or factors[dates[-1]] != (1., 0.):
        raise Invalid('incomplete_factors')
    return dates, factors


def _series(m, symbol, code, body, raw, end, prices):
    """Normalize the explicitly adjusted A series or apply dated HK/US factors."""
    instrument = body['data'][code]
    expected = code[2:].rpartition('.')[0] if m == 'US' else code[2:]
    if expected != symbol or instrument['qt'][code][2] != code[2:]:
        raise Invalid('quote_identity')
    key = 'qfqday' if m == 'CN' else 'day'
    if not instrument.get(key):
        raise Invalid('no_'+key)
    if m != 'CN':
        dates, factors = _factors(m, symbol, raw, end)
    days = _days(m, end)
    sessions = set(days)
    observed = {}
    for row in instrument[key]:
        day = date.fromisoformat(row[0])
        if day < days[0]:
            continue
        if day in observed or day not in sessions:
            raise Invalid('duplicate_or_foreign_session')
        if row[5] is None or float(row[5]) == 0:
            observed[day] = None
            continue
        _, price, high, low, _ = map(_number, row[1:6])
        if not low <= price <= high:
            raise Invalid('invalid_ohlc')
        if m == 'CN':
            observed[day] = [price, price]
        else:
            i = bisect_right(dates, day)-1
            observed[day] = ([price, _number(price*factors[dates[i]][0]+factors[dates[i]][1])]
                             if i >= 0 else None)
    points = [observed.get(d) for d in days]
    _verify(m, points, prices)
    return points


def _verify(m, points, prices):
    if len(prices) != 60 or not points or not points[-1] or not _matches(points[-1][1], prices[-1]):
        raise Invalid('end_close_conflict')
    # CN qfqday can differ before an ex-date. Compare only the anchored final close.
    if m != 'CN' and any(bar and not _matches(bar[0], p)
                         for bar, p in zip(points[-60:], prices)):
        raise Invalid('overlap_conflict')


def _empty(end, reason):
    return dict(session_date=str(end), checked_at=None, source=None, quality='missing',
                return_120s_pct=None, return_250s_pct=None, high_gap_250s_pct=None,
                start_120s=None, start_250s=None, risk_flags=[], missing_reason=reason)


def _describe(m, row, end, entry, cutoff):
    checked = datetime.fromisoformat(entry['checked_at'])
    if checked.tzinfo is None or checked > cutoff or _current(m, checked) != end:
        raise Invalid('observation_cutoff')
    result = _empty(end, entry.get('reason'))
    result.update(source=SOURCES[m], checked_at=checked.isoformat())
    if 'points' not in entry:
        return result
    points, days = entry['points'], _days(m, end)
    if len(points) != len(days) or entry['start'] != str(days[0]):
        raise Invalid('calendar_changed')
    _verify(m, points, row['prices'])
    for n in (120, 250):
        if len(days) < n+1 or any(not x for x in points[-n-1:]):
            result['missing_reason'] = f'incomplete_{n}s'
            break
        prices = [_number(x[1]) for x in points[-n-1:]]
        if any(not .55 < b/a < 1.8 for a,b in zip(prices, prices[1:])):
            result['missing_reason'] = f'abnormal_jump_{n}s'
            result['risk_flags'].append('复权跳变待核')
            break
        result[f'return_{n}s_pct'] = round(100*(prices[-1]/prices[0]-1), 2)
        result[f'start_{n}s'] = str(days[-n-1])
        result['quality'] = 'partial' if n == 120 else 'ok'
        if n == 250:
            gap = 100*(prices[-1]/max(prices[-250:])-1)
            result['high_gap_250s_pct'] = round(gap, 2)
            if gap <= -25:
                result['risk_flags'].append('较250日高点回落至少25%')
    return result


def _path(root, m, end):
    return Path(root)/'data/market_evidence/adjusted'/f'{m}.{end}.v1.json.gz'


def _load(path, m, end):
    try:
        with gzip.open(path, 'rt', encoding='utf8') as stream:
            book = json.loads(stream.read(6_000_000))
        if (book['market'] == m and book['session_date'] == str(end)
                and book['source'] == SOURCES[m] and isinstance(book['rows'], dict)):
            return book['rows']
    except (OSError, EOFError, zlib.error, *INVALID):
        pass
    return {}


def context(root: Path, data: dict, end: date, *, cutoff=None) -> dict:
    """Pure local read. A historical replay can pass the original as-of timestamp."""
    m = data['market']
    if m not in SOURCES or data.get('session_date') != str(end):
        return {}
    cache = _load(_path(root, m, end), m, end)
    now = datetime.now(timezone.utc)
    if cutoff is not None and cutoff.tzinfo is None:
        raise ValueError('aware cutoff required')
    cutoff = min(cutoff, now) if cutoff else now
    out = {}
    for row in data['rows']:
        sym = row['symbol']
        if sym not in cache:
            out[sym] = _empty(end, 'not_collected')
            continue
        try:
            out[sym] = _describe(m, row, end, cache[sym], cutoff)
        except Invalid as exc:
            out[sym] = _empty(end, str(exc))
        except INVALID:
            out[sym] = _empty(end, 'invalid_history')
    from modules.monitor import long_supplement
    long_supplement.apply(root,data,end,out,cutoff)
    return out


def _get(url, until, params=None):
    left = until - time.monotonic()
    if left <= .4:
        raise TimeoutError
    reply = requests.get(url, params=params, timeout=(min(2.,left/3), min(4.,left*2/3)))
    if reply.status_code in (401, 403, 429, 501):
        raise Limited
    reply.raise_for_status()
    if len(reply.content) > 400_000:
        raise Invalid('oversize_response')
    return reply


def _codes(m, selected, until):
    if m == 'US':
        body = _get('https://qt.gtimg.cn/q='+','.join('us'+s for s in selected), until)
        codes = {}
        for line in body.content.decode('gbk','ignore').splitlines():
            fields = line.split('~')
            if len(fields) >= 3:
                base, _, venue = fields[2].rpartition('.')
                if (base in selected and venue in ('OQ','N','AM')
                        and fields[0].startswith('v_us'+base+'=')):
                    codes[base] = 'us'+fields[2]
        return codes
    if m == 'HK':
        return {s:'hk'+s for s in selected}
    return {s:('bj' if s.startswith(('8','92')) else 'sh' if s.startswith(('6','9')) else 'sz')+s
            for s in selected}


def refresh(root: Path, data: dict, end: date, symbols: list[str], *, limit=32, budget=25) -> dict:
    """Single scheduled writer, priority order supplied by the board. No retroactive fetch."""
    m = data['market']
    if (m not in SOURCES or data.get('session_date') != str(end)
            or _current(m, datetime.now(timezone.utc)) != end or len(_days(m, end)) < 121):
        return {'wrong_session': 1}
    path = _path(root, m, end)
    cache = _load(path, m, end)
    rows = {r['symbol']:r for r in data['rows']}
    selected = [s for s in dict.fromkeys(symbols) if s in rows and s not in cache
                and re.fullmatch(SYMBOL[m], s)][:max(0,min(80,limit))]
    if not selected or budget <= 0:
        return {'requested': 0}
    until = time.monotonic() + min(180, budget)
    counts = Counter()
    try:
        codes = _codes(m, selected, until)
        for s in selected:
            if time.monotonic() + .7 > until:
                counts['budget_stop'] += 1
                break
            time.sleep(.3)
            counts['requested'] += 1
            try:
                if s not in codes:
                    raise Invalid('unknown_venue')
                code = codes[s]
                query = {'param':f'{code},day,,,285,'+('qfq' if m == 'CN' else '')}
                bars = _get(TENCENT, until, query).json()
                raw = None
                if m != 'CN':
                    link = f'stock/hkstock/{s}/qfq.js' if m == 'HK' else f'us_stock/company/reinstatement/{s}_qfq.js'
                    raw = _get(SINA+link, until).text
                points = _series(m, s, code, bars, raw, end, rows[s]['prices'])
                entry = dict(points=points, start=str(_days(m,end)[0]))
            except Invalid as exc:
                entry = dict(reason=str(exc))
            except requests.RequestException:
                counts['source_error'] += 1
                if counts['source_error'] >= 3:
                    break
                continue
            except INVALID:
                entry = dict(reason='invalid_history')
            now = datetime.now(timezone.utc)
            if _current(m, now) != end:
                counts['session_rolled'] += 1
                break
            entry['checked_at'] = now.isoformat()
            counts[_describe(m, rows[s], end, entry, now)['quality']] += 1
            cache[s] = entry
    except Limited:
        counts['rate_stop'] += 1
    except TimeoutError:
        counts['budget_stop'] += 1
    except requests.RequestException:
        counts['source_error'] += 1
    if cache and counts['requested']:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        tmp = path.with_suffix(f'.{os.getpid()}.tmp')
        try:
            with gzip.open(tmp, 'wt', encoding='utf8', compresslevel=3) as stream:
                json.dump(dict(market=m, session_date=str(end), source=SOURCES[m], rows=cache),
                          stream, allow_nan=False, separators=(',',':'))
            tmp.replace(path)
        finally:
            tmp.unlink(missing_ok=True)
    return dict(counts)
