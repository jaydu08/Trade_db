"""Public event leads for the exact archived TG lists. Local reads only."""
from collections import Counter
from datetime import date, datetime, timedelta
import hashlib
import json
import logging
import re
from urllib.parse import urlsplit

from modules.monitor import daily_catalyst as dc
from modules.monitor.slow_trend import endpoint, sessions, trading

LOG = logging.getLogger(__name__)
FOLDERS = {1: 'history', 7: 'weekly', 30: 'monthly'}
PERIODS = {1: 'daily', 7: 'weekly', 30: 'monthly'}
MARKET_BYTES = 145_000
# Do not export tracking parameters, prompts, news bodies or unreduced model answers.
SENSITIVE = re.compile(r'[\x00-\x1f]|sk-[\w-]{12,}|[\w.+-]+@[\w.-]+\.\w+|'
                       r'(?:api[_-]?key|password|bearer|secret|access[_-]?token)[ :=]+', re.I)


def encode(obj):
    return (json.dumps(obj, ensure_ascii=False, separators=(',', ':'), allow_nan=False) + '\n').encode()


def relative_path(days, archive):
    return f'agent/v1/stock_events/{FOLDERS[days]}/{date.fromisoformat(archive)}.json'


def _load(path, market, day):
    if not path.is_file() or path.stat().st_size > 1_000_000:
        return {}
    data = json.loads(path.read_bytes())
    if isinstance(data, dict) and data.get('market') == market and data.get('date') == day:
        return data
    return {}


def _board(root, market, session):
    # US prices used to carry the Beijing archive key, even in price_date.
    day = str(session + timedelta(days=int(market == 'US')))
    board = _load(root/'data/tg_daily_boards'/f'{market}_{day}.json', market, day)
    rows = board.get('items')
    if (board.get('board_source') != 'tg_selected_snapshot'
            or not isinstance(rows, list) or len(rows) > 60):
        return None
    seen = set()
    for row in rows:
        symbol = dc._symbol(market, row)
        name = row.get('name')
        if (not symbol or symbol in seen or not isinstance(name, str) or not name.strip()
                or len(name) > 110 or SENSITIVE.search(name)
                or row.get('price_date') not in (None, day, str(session))):
            return None
        seen.add(symbol)
    return board


def _dated(root, board, cutoff):
    market, day = board['market'], board['date']
    data = _load(root/'data/daily_catalysts'/f'{market}_{day}.json', market, day)
    if not isinstance(data.get('events'), dict):
        return None, 'not_collected'
    stamp = datetime.fromisoformat(data['checked_at'])
    if not stamp.tzinfo or not dc.window(market, day)[1] <= stamp <= cutoff:
        return None, 'outside_collection_cutoff'
    items = dc.attach_daily_catalysts(board, events=data['events'])['items']
    return {dc._symbol(market, row): row['catalyst_event'] for row in items}, stamp.isoformat()


def _public(event):
    url = urlsplit(event['url'])
    query = ''
    if url.query and event['source'] != 'Yahoo Finance':
        # Only the numeric publisher article ID is needed to open this JS reader.
        article = re.fullmatch(r'(artid=\d{1,14})(?:\?recid=\d+\?qtype=\d+)?', url.query)
        if url.netloc != 'app.dahecube.com' or url.path != '/nweb/pc/article.html' or not article:
            return None
        query = article[1]
    if url.username or url.password or url.fragment:
        return None
    link = url._replace(query=query).geturl()
    kind = ('filing' if event['kind'] == '公告' else
            'question' if dc.needs_context(event) else 'news')
    public = dict(date=event['date'], published_at=event['published_at'],
                  precision=event.get('precision', 'time'), source=event['source'],
                  kind=kind, title=event['title'], summary_zh=event.get('summary_zh'), url=link)
    if any(SENSITIVE.search(v) for v in public.values() if isinstance(v, str)):
        return None
    return public


def _market(root, market, end, days, cutoff, archive):
    start = end - timedelta(days=days-1)
    selected = {}
    counts = Counter()
    entries = {}
    checked = {}
    skipped = {}
    prior = {}
    if days == 1:
        for session in sessions(market, end - timedelta(days=1), 5):
            try:
                b = _board(root, market, session)
                if b is not None:
                    prior[str(session)] = {dc._symbol(market, r) for r in b['items']}
            except (OSError, TypeError, ValueError, KeyError, AttributeError):
                pass
    expected = [start + timedelta(days=n) for n in range(days)
                if trading(market, start + timedelta(days=n))]
    for session in expected:
        day = str(session)
        try:
            board = _board(root, market, session)
        except (OSError, TypeError, ValueError, KeyError, AttributeError):
            board = None
        if board is None:
            skipped[day] = 'missing_or_invalid_board'
            continue
        try:
            events, note = _dated(root, board, cutoff)
        except (OSError, TypeError, ValueError, KeyError, AttributeError):
            events, note = None, 'invalid_event_file'
        if events is None:
            skipped[day] = note
        else:
            checked[day] = note
        for rank, row in enumerate(board['items'], 1):
            sym = dc._symbol(market, row)
            record = selected.setdefault(sym, dict(symbol=sym, name=row['name'], selected_sessions=[]))
            record['selected_sessions'].append(day)
            record['last_rank'] = rank
            if days == 1:
                hits = sum(sym in symbols for symbols in prior.values())
                record['prior_5s_hits'] = hits
                record['new_to_5s'] = False if hits else (True if len(prior) == 5 else None)
            if events is None:
                continue
            event = events.get(sym)
            if not event:
                counts['no_verified_lead'] += 1
                continue
            item = _public(event)
            if not item:
                counts['not_exportable'] += 1
                continue
            if days != 1 and item['date'] < str(start):
                counts['published_before_window'] += 1
                continue
            # A repeat on multiple boards is a single source, never multiple confirmations.
            key = (sym, item['url'])
            if key in entries:
                entries[key]['matched_sessions'].append(day)
                continue
            entries[key] = dict(symbol=sym, matched_sessions=[day],
                                published_on_first_match=item['date'] == day, **item)
    events = sorted(entries.values(), key=lambda r: (r['date'], r['matched_sessions'][-1]), reverse=True)
    result = dict(session_date=str(end), start_date=str(start), close_at=dc.window(
        market, str(end + timedelta(days=int(market == 'US'))))[1].isoformat(),
        expected_sessions=len(expected), checked_sessions=checked, missing_sessions=skipped,
        selected=list(selected.values()), events=[], excluded=dict(counts),
        coverage='partial' if checked and skipped else ('observed' if checked else 'missing'))
    if days == 1:
        result['prior_sessions_observed'] = sorted(prior)
        # Compare with the preceding scheduled weekday's close, including NY holidays.
        prior_day = date.fromisoformat(archive) - timedelta(days=1)
        while prior_day.weekday() >= 5:
            prior_day -= timedelta(days=1)
        prior_cutoff = datetime.combine(prior_day, datetime.min.time(), dc.CHINA).replace(hour=19)
        result['previous_close_only'] = end <= endpoint(market, prior_cutoff)
    remaining = MARKET_BYTES - len(encode(result)) - 160
    for event in events:
        size = len(encode(event)) + 1
        if size > remaining:
            break
        remaining -= size
        result['events'].append(event)
    result['omitted_for_size'] = len(events) - len(result['events'])
    if result['omitted_for_size']:
        result['coverage'] = 'partial'
    result['symbols_with_events'] = len({e['symbol'] for e in result['events']})
    if len(encode(result)) > MARKET_BYTES:
        raise ValueError('oversized selection history')
    return result


def build(root, parent, days, *, preview=False):
    cutoff = datetime.fromisoformat(parent['generated_at'])
    if cutoff.tzinfo is None:
        raise ValueError('timezone required')
    markets = {}
    for market in dc.MARKETS:
        session = parent['session_date'].get(market)
        empty = dict(session_date=session, coverage='missing', selected=[], events=[])
        try:
            end = endpoint(market, cutoff)
            if str(end) != session:
                markets[market] = dict(empty, missing_reason='no_aligned_completed_session')
                continue
            markets[market] = _market(root, market, end, days, cutoff, parent['archive_date'])
        except Exception as exc:
            LOG.warning('stock events unavailable %s (%s)', market, type(exc).__name__)
            markets[market] = dict(empty, missing_reason='invalid_or_unavailable_inputs')
    return dict(schema_version='1.0', period=PERIODS[days], archive_date=parent['archive_date'],
                generated_at=parent['generated_at'], parent_snapshot_id=None if preview else parent['snapshot_id'],
                run_kind='standalone_preview' if preview else 'linked', window_days=days,
                scope='TG 当日精选，按交易所当地收盘归档。日榜单次匹配回看含当日5自然日，周月仅保留两端均在7/30自然日内的入榜及报道。'
                      '入榜时间与报道时间分开。报道不证明价格因果。缺档、无匹配均不表示没有重大事件。',
                markets=markets)


def reference(days, archive, raw):
    return dict(branch='agent-data', path=relative_path(days, archive),
                sha256=hashlib.sha256(raw).hexdigest())


def validate(parent, days, ref, raw):
    data = json.loads(raw)
    if (len(raw) > 450_000 or ref != reference(days, parent['archive_date'], raw)
            or data['run_kind'] != 'linked' or data['period'] != PERIODS[days]
            or data['window_days'] != days or data['parent_snapshot_id'] != parent['snapshot_id']
            or data['archive_date'] != parent['archive_date'] or data['generated_at'] != parent['generated_at']
            or set(data['markets']) != set(dc.MARKETS)):
        raise ValueError('event archive link mismatch')
    for m, block in data['markets'].items():
        if block['session_date'] != parent['session_date'].get(m):
            raise ValueError('event market date mismatch')
        symbols = {r['symbol']: r['selected_sessions'] for r in block['selected']}
        for event in block['events']:
            if (not set(event['matched_sessions']) <= set(symbols.get(event['symbol'], []))
                    or not set(event['matched_sessions']) <= set(block['checked_sessions'])
                    or event['date'] > min(event['matched_sessions'])
                    or (days != 1 and event['date'] < block['start_date'])):
                raise ValueError('event selection mismatch')
