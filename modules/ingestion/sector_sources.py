"""Supplementary iShares equity catalogues, kept separate from the primary funds.

Ticker identity is local to the exchange and market currency on the same line.
No issuer names, domicile, or underlying share identifiers are used for joining.
"""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timezone
import io
import json
import logging
import os
import re
from tempfile import NamedTemporaryFile

import requests

from modules.ingestion.listed_sectors import HOLDINGS, SECTORS, current, priced_holding


LOG = logging.getLogger(__name__)
FUNDS = {
    'IWM': ('239710/ishares-russell-2000-etf', 'iShares Russell 2000 ETF'),
    'IWC': ('239716/ishares-micro-cap-etf', 'iShares Micro-Cap ETF'),
    'IWV': ('239714/ishares-russell-3000-etf', 'iShares Russell 3000 ETF'),
    'IXUS': ('244048/ishares-core-msci-total-international-stock-etf',
             'iShares Core MSCI Total International Stock ETF'),
    'IEFA': ('244049/ishares-core-msci-eafe-etf', 'iShares Core MSCI EAFE ETF'),
}
SUPPLEMENTS = {'US': ('IWM','IWC','IWV','IXUS'), 'HK': ('IEFA','IXUS')}
SOURCES = {m:frozenset('iShares '+fund for fund in names) for m,names in SUPPLEMENTS.items()}
US_VENUES = {'NYSE','NASDAQ','Nyse Mkt Llc','Cboe BZX','TXE'}
HK_VENUE = 'Hong Kong Exchanges And Clearing Ltd'
FIELDS = ('Ticker','Sector','Asset Class','Exchange','Market Currency')
KNOWN = frozenset(SECTORS.values())
PATTERNS = {'HK':re.compile(r'[0-9]{5}'), 'US':re.compile(r'[A-Z]{1,5}(?:\.[AB])?')}


def _parse(fund, text):
    rows = csv.reader(io.StringIO(text))
    if next(rows)[0].lstrip('\ufeff') != FUNDS[fund][1]:
        raise ValueError('fund identity mismatch')
    when = next(rows)
    if when[0] != 'Fund Holdings as of':
        raise ValueError('missing holdings date')
    asof = datetime.strptime(when[1],'%b %d, %Y').date()
    header = next(row for row in rows if row and row[0]=='Ticker')
    if any(header.count(k)!=1 for k in FIELDS):
        raise ValueError('ambiguous holdings header')
    indices = [header.index(k) for k in FIELDS]
    labels = {m:{} for m in SUPPLEMENTS if fund in SUPPLEMENTS[m]}
    for row in rows:
        if len(row) != len(header) or not priced_holding(dict(zip(header,row))):
            continue
        symbol, sector, kind, exchange, currency = (row[i].strip() for i in indices)
        if kind != 'Equity' or sector not in SECTORS:
            continue
        if currency=='USD' and exchange in US_VENUES:
            market = 'US'
            symbol = re.sub(r' ([AB])$', r'.\1', symbol)
        elif currency=='HKD' and exchange==HK_VENUE and re.fullmatch(r'[0-9]{1,5}',symbol):
            market = 'HK'
            symbol = symbol.zfill(5)
        else:
            continue
        if market not in labels or not PATTERNS[market].fullmatch(symbol):
            continue
        mapping = labels[market]
        label = SECTORS[sector]
        mapping[symbol] = label if mapping.get(symbol,label)==label else None
    if not any(labels.values()):
        raise ValueError('no eligible holdings')
    return dict(fund=fund, asof=str(asof), labels=labels)


def _read(path, end):
    try:
        payload = json.loads(path.read_text(encoding='utf-8'))
        return payload if current(payload,end) else {}
    except (OSError,ValueError):
        return {}


def _download(fund):
    url = 'https://www.ishares.com/us/products/'+FUNDS[fund][0]+'/latest-holdings.csv'
    with requests.get(url,timeout=(3,8),stream=True) as response:
        response.raise_for_status()
        raw = bytearray()
        for chunk in response.iter_content(65536):
            raw.extend(chunk)
            if len(raw)>3_000_000:
                raise ValueError('oversize holdings')
    return dict(_parse(fund,raw.decode('utf-8-sig')),url=url)


def _obtain(folder, fund, end):
    # IXUS is shared across markets. One atomic catalogue captures both venues.
    path = folder / f'{fund}.listed-v1.json'
    old = _read(path,end)
    if old.get('fund') != fund:
        old = {}
    if old.get('checked_session')==str(end):
        return old
    try:
        fresh = _download(fund)
    except (ValueError,IndexError,KeyError,csv.Error,StopIteration,requests.RequestException) as exc:
        LOG.warning('%s holdings unavailable (%s)',fund,type(exc).__name__)
        return old
    if not current(fresh,end) or fresh['asof']<old.get('asof',''):
        return old
    fresh.update(checked_session=str(end),checked_at=datetime.now(timezone.utc).isoformat())
    temp = None
    try:
        with NamedTemporaryFile('w',dir=folder,encoding='utf-8',delete=False) as stream:
            temp = stream.name
            json.dump(fresh,stream,ensure_ascii=False,separators=(',',':'))
        os.replace(temp,path)
        temp = None
    except OSError as exc:
        LOG.warning('%s sector cache unavailable (%s)',fund,type(exc).__name__)
    finally:
        if temp:
            try:
                os.unlink(temp)
            except OSError:
                pass
    return fresh


def catalog(market, end, folder, *, conflicts=None, include_primary=False, cache_only=False):
    """Return additions by default. Conflicts are also excluded from lower-priority sources."""
    if market not in SUPPLEMENTS:
        return {}
    primary = set()
    hits = defaultdict(list)

    def include(fund, data, original):
        if not current(data,end):
            return
        labels = data['labels'] if original else data['labels'].get(market)
        if not isinstance(labels,dict):
            return
        for symbol,label in labels.items():
            if not PATTERNS[market].fullmatch(symbol):
                continue
            if original:
                primary.add(symbol)
            valid = isinstance(label,str) and label in KNOWN
            hits[symbol].append((data['asof'],fund,label if valid else None))

    # Inspect the unmerged per-fund catalogues. A conflict omitted by the primary
    # merge must not silently become eligible through a supplementary fund.
    for fund in HOLDINGS[market]:
        include(fund,_read(folder/f'{fund}.sectors.json',end),True)
    funds = SUPPLEMENTS[market]
    if cache_only:
        for fund in funds:
            data = _read(folder / f'{fund}.listed-v1.json',end)
            if data.get('fund') == fund:
                include(fund,data,False)
    else:
        with ThreadPoolExecutor(max_workers=2) as workers:
            for fund,data in zip(funds,workers.map(lambda f:_obtain(folder,f,end),funds)):
                include(fund,data,False)
    result = {}
    for symbol,rows in hits.items():
        if not rows[0][2] or len({row[2] for row in rows})!=1:
            if conflicts is not None:
                conflicts.add(symbol)
        elif include_primary or symbol not in primary:
            stamp,fund,label = max(rows)
            result[symbol] = [label,'iShares '+fund,stamp]
    return result
