"""Read-only enrichment of published signals. No changes to the frozen ranking or tags."""
from datetime import date, datetime, timedelta
import json
import logging
import os
import math
import sqlite3
from statistics import median, mean
import time

from modules.monitor import slow_trend as st
from modules.monitor.adjusted_ranking import prices, vector, discontinuity
from modules.monitor.equity_signals import scan, residual
from modules.monitor.trend_stages import paths

LOG = logging.getLogger(__name__)
FIELDS = ('return_20d', 'return_60d', 'relative_rank_change_pp', 'high_gap_pct',
          'volume_ratio', 'peer_excess_5s_pp', 'peer_wins_4w', 'defense_pp',
          'defense_days', 'residual_z', 'sector', 'name')


def _return(p, n, end=-1):
    return 100 * (p[end] / p[end-n] - 1)


def _logs(p):
    return [math.log(b/a) for a, b in zip(p, p[1:])]


def _medians(rows):
    return [median(col) for col in zip(*rows)]


def compare(p, v, sector, pool, days):
    """Compare an external stock with the original cross section, never add it to the pool."""
    out = {}
    for n in (20, 60):
        base = max(d for d in days if d <= days[-1]-timedelta(days=n))
        if base >= days[-len(p)]:
            out[f'return_{n}d'] = round(100*(p[-1]/p[days.index(base)-len(days)]-1), 2)
    if len(p) == 60:
        out['high_gap_pct'] = round(100*(p[-1]/max(p)-1), 2)
    if v and len(v) >= 25 and median(v[-25:-5]) > 0:
        out['volume_ratio'] = round(median(v[-5:])/median(v[-25:-5]), 2)
    if len(pool) < 2:
        return out
    def rank(i):
        x = _return(p, 5, i)
        values = [_return(a, 5, i) for a, _ in pool]
        return 100 * (sum(t < x for t in values) + .5*values.count(x)) / len(values)
    out['relative_rank_change_pp'] = round(rank(-1)-rank(-6), 2)
    losses = []
    for i in range(-20, 0):
        benchmark = median(_return(a, 1, i) for a, _ in pool)
        if benchmark < 0:
            losses.append(_return(p, 1, i) - benchmark)
    out['defense_days'] = len(losses)
    if len(losses) >= 4:
        out['defense_pp'] = round(mean(losses), 3)
    peers = [a for a, label in pool if sector and label == sector]
    if len(peers) >= 5:
        delta = [_return(p, 5, i)-median(_return(a, 5, i) for a in peers)
                 for i in (-1, -6, -11, -16)]
        out.update(peer_excess_5s_pp=round(delta[0], 2), peer_wins_4w=sum(x > 0 for x in delta))
        if len(p) == 60:
            z = residual(_logs(p), _medians(_logs(a) for a, _ in pool), _medians(_logs(a) for a in peers))
            if z is not None:
                out['residual_z'] = round(z, 2)
    return out


def _extension(m, code, days, raw):
    history = st.history(m, code)
    extended = [history[d][0] for d in days]
    if all(math.isclose(a, b, rel_tol=.0001) for a, b in zip(extended[-len(raw):], raw)):
        return extended[:-len(raw)] + list(raw)
    return raw


def build(root, board, data, online=True):
    from modules.monitor import follow_sources, adjustment_sources, trend_follow
    m = board['market']
    end = date.fromisoformat(board['session_date'])
    if (data['market'] != m or data['session_date'] != str(end)
            or data.get('price_basis') != 'qfq' or board['version'] != st.VERSION):
        raise ValueError('unaligned risk panel')
    days = st.sessions(m, end, 60)
    rows = st.features(data)
    scan(data, rows)
    paths(data, rows)
    labels = data.get('sector_map', {})
    bars = {r['symbol']: prices(r) for r in data['rows']}
    pool = [(bars[r['symbol']], r['sector']) for r in rows]
    by = {r['symbol']: r for r in rows}
    result = {}
    external = {}
    for hit in board['signals']:
        s = hit['symbol']
        r = by.get(s)
        if not r:
            external[s] = hit
            continue
        if not math.isclose(hit['price'], r['price'], rel_tol=.0001):
            continue
        values = {k:r[k] for k in FIELDS if r.get(k) is not None}
        values.update(volume_ratio=r['turnover_5v20'])
        result[s] = {k:round(v, 2) if isinstance(v, float) and k != 'defense_pp' else v
                     for k,v in values.items() if v is not None}

    if not external:
        return result
    try:
        factors = adjustment_sources.load(root, m, end)
        local = trend_follow.archived_paths(root, m, end, list(external))
        local.update(follow_sources.paths(root, m, end, list(external), online=False))
        with sqlite3.connect(f'file:{root}/data/meta.db?mode=ro', uri=True) as db:
            names = {st.canonical(s, m): name for s,name in db.execute(
                'SELECT symbol,name FROM asset WHERE market=?', (m,)) if name}
    except Exception as exc:
        LOG.warning('Supplemental risk bars unavailable %s', type(exc).__name__)
        return result
    deadline = time.monotonic()+35
    counters = st.us_counters(list(external)) if online and m=='US' else {}
    for s, hit in external.items():
        sector = hit.get('sector') or (labels.get(s) or [None])[0]
        result[s] = {k:v for k,v in [('sector',sector),('name',names.get(s))] if v}
        item = local.get(s)
        if not item:
            continue
        raw = item['prices']
        p = vector(factors.get(s), days[-len(raw):], raw)
        if (len(p)<25 or not math.isclose(hit['price'], p[-1], rel_tol=.0001)
                or abs(hit['return_5s']-_return(p,5))>.011):
            continue
        if online and len(p)<60 and time.monotonic()<deadline:
            try:
                time.sleep(.35)
                longer = _extension(m, counters[s] if m=='US' else s, days, raw)
                adjusted = vector(factors.get(s), days, longer)
                if len(adjusted)==60 and all(.55<b/a<1.8 for a,b in zip(adjusted,adjusted[1:])):
                    p,raw = adjusted,longer
            except Exception as exc:
                LOG.info('Incomplete 60-session extension %s %s %s',m,s,type(exc).__name__)
        v = item.get('volume') if hit.get('coverage')=='price_volume_only' and not discontinuity(raw,p) else None
        result[s].update(compare(p, v, sector, pool, days))
    return result


def _path(root, m, end):
    return root/'data/market_evidence'/f'{m}.{end}.risk-details.json'


def publish(root, board, data, online=True):
    import tempfile
    if not board.get('signals') or data.get('price_basis') != 'qfq':
        return
    path = _path(root, board['market'], board['session_date'])
    if path.exists():
        old = json.loads(path.read_bytes())
        if old.get('board_time') == board['generated_at']:
            return
    values = build(root, board, data, online)
    payload = dict(board_time=board['generated_at'], checked_at=datetime.now(st.BJT).isoformat(),
                   values=values)
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(payload, allow_nan=False, ensure_ascii=False).encode()
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        out.write(encoded)
    os.replace(out.name, path)


def apply(root, m, end, generated_at, signals, now):
    try:
        doc = json.loads(_path(root, m, end).read_bytes())
        if doc['board_time'] != generated_at or datetime.fromisoformat(doc['checked_at']) > now:
            return
        for hit in signals:
            extra = doc['values'].get(hit['symbol'], {})
            for k in FIELDS:
                if k in extra and (hit.get(k) is None or (k=='name' and hit.get(k)==hit['symbol'])):
                    hit[k] = extra[k]
    except (OSError, KeyError, TypeError, ValueError, AttributeError):
        return
