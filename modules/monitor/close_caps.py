"""Supplement display data only on a matching unadjusted regular close."""
from datetime import datetime
import json
import math
import os
import tempfile

from modules.monitor.slow_trend import BJT, closed_quote


def _path(root, m, end):
    return root/'data/market_evidence'/f'{m}.{end}.close-caps.json'


def save(root, m, end, quotes):
    rows = {}
    for sym,q in quotes.items():
        price, cap = q.get('price'), q.get('market_cap')
        if (not price or not cap or not math.isfinite(price) or not math.isfinite(cap)
                or price <= 0 or cap <= 0 or q.get('provider') != 'Tencent'
                or q.get('currency') != {'CN':'CNY','HK':'HKD','US':'USD'}[m]
                or (m=='US' and not q.get('us_cash_identity_verified'))
                or not closed_quote(q,m,end)):
            continue
        rows[sym] = [price, cap/1e8, q.get('name') or '']
    if not rows:
        return
    path = _path(root,m,end)
    path.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(json.dumps(dict(market=m, session=str(end), checked=datetime.now(BJT).isoformat(),
                                rows=rows),allow_nan=False).encode())
    os.replace(f.name,path)


def overlay(root, m, end, panel, caps, names, cutoff=None):
    try:
        obj = json.loads(_path(root,m,end).read_bytes())
        if obj['market'] != m or obj['session'] != str(end):
            return
        if cutoff and datetime.fromisoformat(obj['checked']) > cutoff:
            return
        for sym, (price, cap, name) in obj['rows'].items():
            bar = panel.get(sym,{}).get(end)
            if (bar and bar[0] and math.isclose(price,bar[0],rel_tol=.0001)
                    and cap>0 and math.isfinite(cap)):
                if not caps.get(sym):
                    caps[sym] = cap
                if name and names.get(sym) in (None,'',sym):
                    names[sym] = name
    except (OSError, KeyError, TypeError, ValueError, AttributeError):
        return
