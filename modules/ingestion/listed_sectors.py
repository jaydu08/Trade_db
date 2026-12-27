"""Industry labels only. Keep prices, signal membership and weights independent of fund holdings."""
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, timezone
import csv
import io
import json
import logging
import math
import re
import sqlite3

import requests

from modules.market_sessions import us_ticker

LOG = logging.getLogger(__name__)
HOLDINGS = {'CN': (), 'HK': ('MCHI', 'EWH', 'IEMG'), 'US': ('ITOT',)}

FUNDS = {
    'ITOT': ('239724/ishares-core-s-p-total-u-s-stock-market-etf', 'iShares Core S&P Total U.S. Stock Market ETF'),
    'MCHI': ('239619/ishares-msci-china-etf', 'iShares MSCI China ETF'),
    'EWH': ('239657/ishares-msci-hong-kong-etf', 'iShares MSCI Hong Kong ETF'),
    'IEMG': ('244050/ishares-core-msci-emerging-markets-etf', 'iShares Core MSCI Emerging Markets ETF'),
}
SECTORS = {
    'Energy':'能源', 'Health Care':'医疗健康', 'Financials':'金融', 'Materials':'基础材料',
    'Industrials':'工业', 'Consumer Discretionary':'可选消费', 'Consumer Staples':'必选消费',
    'Utilities':'公用事业', 'Information Technology':'信息技术', 'Real Estate':'房地产',
    'Communication':'通信服务', 'Communication Services':'通信服务',
}


def priced_holding(item):
    # A reused HK ticker can include a zero-valued holding in the former issuer.
    # Never use that line to classify the currently traded security.
    if 'Price' not in item:
        return True
    try:
        price=float(item['Price'].replace(',',''))
        return math.isfinite(price) and price>0
    except (ValueError,AttributeError):
        return False


def parse_labels(fund, text):
    records=csv.reader(io.StringIO(text))
    if next(records)[0].lstrip('\ufeff') != FUNDS[fund][1]:
        raise ValueError('fund identity mismatch')
    header=next(records)
    if header[0] != 'Fund Holdings as of':
        raise ValueError('holdings date missing')
    day=datetime.strptime(header[1],'%b %d, %Y').date()
    fields=next(r for r in records if r and r[0]=='Ticker')
    labels={}
    for row in records:
        if len(row)!=len(fields):
            continue
        item=dict(zip(fields,row))
        if not priced_holding(item) or item['Asset Class']!='Equity' or item['Sector'] not in SECTORS:
            continue
        symbol=item['Ticker'].strip()
        if fund=='ITOT':
            if item['Exchange'] not in ('NYSE','NASDAQ','Nyse Mkt Llc','Cboe BZX','TXE') or item['Market Currency']!='USD':
                continue
            symbol=re.sub(r' ([AB])$',r'.\1',symbol)
            if not re.fullmatch(r'[A-Z]{1,5}(?:\.[AB])?',symbol):
                continue
        else:
            if (item['Exchange']!='Hong Kong Exchanges And Clearing Ltd' or item['Market Currency']!='HKD'
                    or not re.fullmatch(r'\d{1,5}',symbol)):
                continue
            symbol=symbol.zfill(5)
        label=SECTORS[item['Sector']]
        labels[symbol]=label if labels.get(symbol,label)==label else None
    if not labels:
        raise ValueError('no verified equity labels')
    return dict(asof=str(day),labels=labels)


def current(payload, end):
    try:
        return (isinstance(payload,dict) and 0 <= (end-date.fromisoformat(payload['asof'])).days <= 10
                and isinstance(payload.get('labels'), dict)
                and date.fromisoformat(payload.get('checked_session',str(end))) <= end)
    except (TypeError, KeyError, ValueError):
        return False


def obtain(folder, fund, end):
    path=folder/(fund+'.sectors.json')
    try:
        stored=json.loads(path.read_text())
    except (ValueError,OSError):
        stored={}
    if current(stored,end) and stored.get('checked_session')==str(end):
        return stored
    url='https://www.ishares.com/us/products/'+FUNDS[fund][0]+'/latest-holdings.csv'
    try:
        with requests.get(url, timeout=(3,8),stream=True) as response:
            response.raise_for_status()
            raw=bytearray()
            for chunk in response.iter_content(32768):
                raw.extend(chunk)
                if len(raw)>2_000_000:
                    raise ValueError('oversize label file')
        result=parse_labels(fund, raw.decode('utf-8-sig'))
        if current(result,end) and (not current(stored,end) or result['asof']>=stored['asof']):
            result.update(checked_session=str(end),checked_at=datetime.now(timezone.utc).isoformat(),url=url)
            tmp=path.with_suffix('.new')
            tmp.write_text(json.dumps(result,ensure_ascii=False))
            tmp.replace(path)
            return result
    except (requests.RequestException,ValueError,KeyError,IndexError,StopIteration,csv.Error):
        pass
    return stored if current(stored,end) else {}


def _canonical(market, raw):
    raw = str(raw or '').strip()
    if market == 'US':
        code = us_ticker(raw)
        return code if re.fullmatch(r'[A-Z]{1,5}(?:\.[AB])?', code) else None
    if market == 'HK':
        return raw.zfill(5) if re.fullmatch(r'\d{1,5}', raw) else None
    return raw if re.fullmatch(r'\d{6}', raw) else None


def _fund_labels(source, market, end):
    hits = defaultdict(list)
    for fund, payload in source.items():
        if fund not in HOLDINGS.get(market, FUNDS) or not current(payload, end):
            continue
        venue = 'US' if fund == 'ITOT' else 'HK'
        for raw, label in payload['labels'].items():
            symbol = _canonical(venue, raw)
            if symbol:
                hits[symbol].append((payload['asof'], fund, label if label in SECTORS.values() else None))
    result = {}
    for symbol, candidates in hits.items():
        if candidates[0][2] and len({c[2] for c in candidates}) == 1:
            asof, fund, sector = max(candidates)
            result[symbol] = [sector, 'iShares '+fund, asof]
    return result


def apply_labels(data, source):
    end=date.fromisoformat(data['session_date'])
    labels = _fund_labels(source, data.get('market'), end)
    for row in data['rows']:
        if row.get('sector') and not row.get('sector_source'):
            row['sector_source']='本地行业映射'
        if row.get('sector_source')=='本地行业映射' and data.get('market','CN') == 'CN':
            continue
        sec, provider, asof = labels.get(row['symbol'], (None, None, None))
        row.update(sector=sec,sector_source=provider,sector_asof=asof)
    data['counts']['classified']=sum(bool(r.get('sector')) for r in data['rows'])
    return labels


def enrich(folder, data, end):
    market=data['market']
    if data['session_date'] != str(end):
        raise ValueError('sector session mismatch')
    # Keep the entire verified catalogue from this read, independent of slow-trend selection.
    data['sector_map'] = apply_labels(data,{fund:obtain(folder,fund,end) for fund in HOLDINGS[market]})


def _columns(db, table):
    return {r[1] for r in db.execute(f'PRAGMA table_info({table})')}


def _dated(db, table, alias):
    cols = _columns(db, table)
    return ''.join(f' AND date({alias}.{col})<=date(:end)' for col in ('created_at','updated_at')
                   if col in cols)


def _industries(db, symbols, params):
    """Keep the historical CN benchmark even for Eastmoney's flattened BK catalogue."""
    fields = _columns(db, 'industry')
    hierarchy = {'level', 'parent_code', 'classification'} <= fields
    cols = 'level,parent_code,classification' if hierarchy else '1,NULL,NULL'
    definitions = {code:(name.strip(), level, parent, scheme) for code,name,level,parent,scheme in
                   db.execute(f'SELECT code,name,{cols} FROM industry i WHERE 1'+_dated(db,'industry','i'),params)
                   if isinstance(name,str) and name.strip()}
    links = defaultdict(list)
    members = defaultdict(set)
    for raw,code,primary in db.execute(
            'SELECT symbol,industry_code,is_primary FROM asset_industry_link l WHERE 1'
            +_dated(db,'asset_industry_link','l'),params):
        if raw not in symbols or code not in definitions:
            continue
        label, level, parent, scheme = definitions[code]
        if level not in (1,2,3):
            continue
        if (params['market']=='CN' and scheme=='eastmoney' and level==1 and not parent
                and re.fullmatch(r'BK\d+', str(code))):
            members[code].add(symbols[raw])
        root, depth = label, level
        while depth > 1 and parent in definitions:
            name, next_depth, parent, family = definitions[parent]
            if family != scheme or next_depth != depth - 1:
                break
            root, depth = name, next_depth
        if depth == 1:
            links[symbols[raw]].append((bool(primary), root, level, label, code))
    for symbol, rows in links.items():
        chosen = [r for r in rows if r[0]] or rows
        codes = sorted({r[4] for r in chosen})
        if len(codes)>1 and all(code in members for code in codes):
            # This feed tags every BK board as a primary level-1 industry. The old
            # ranker sorted by is_primary DESC, code ASC. Codes alone do not imply
            # depth. A strict subset is a narrower observed cohort, not a formal level.
            narrow = next((code for code in codes[1:] if all(
                members[code] < members[other] for other in codes if other!=code)), None)
            names = [definitions[code][0] for code in codes]
            yield symbol,names[0],definitions[narrow][0] if narrow else None,names
            continue
        roots = {r[1] for r in chosen}
        if len(roots) != 1:
            continue
        root = roots.pop()
        children = [r for r in rows if r[1] == root and r[2] > 1]
        depth = max((r[2] for r in children), default=1)
        leaves = {r[3] for r in children if r[2] == depth}
        yield symbol,root,leaves.pop() if len(leaves)==1 else None,[]


def _local_metadata(path, market, end):
    """Read a single local snapshot. Never run narrative inference or look up live issuer profiles."""
    labels, details = {}, {}
    params = {'market': market, 'end': str(end)}
    with closing(sqlite3.connect(f'file:{path}?mode=ro', uri=True, timeout=2)) as db:
        db.execute('BEGIN')
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if 'asset' not in tables:
            return labels, details, False
        stock = " AND asset_type='STOCK'" if 'asset_type' in _columns(db,'asset') else ''
        identities = defaultdict(list)
        for (raw,) in db.execute('SELECT symbol FROM asset WHERE market=:market'+stock, params):
            symbol = _canonical(market, raw)
            if symbol:
                identities[symbol].append(raw)
        symbols = {items[0]:symbol for symbol,items in identities.items() if len(items)==1}
        has_industries = {'industry','asset_industry_link'} <= tables
        if has_industries:
            for symbol,root,child,alternatives in _industries(db, symbols, params):
                if market == 'CN':
                    # Local audit timestamps describe writes, not an effective classification date.
                    labels[symbol] = [root,'本地行业映射',None]
                if child or alternatives:
                    row = details[symbol] = dict(subindustry=child, themes=[])
                    if alternatives:
                        row['industry_labels'] = alternatives
                    if child:
                        row['subindustry_source'] = '东财行业成分严格子集' if alternatives else '本地行业映射'
        if {'concept','asset_concept_link'} <= tables and 'source' in _columns(db,'concept'):
            fields = _columns(db,'asset_concept_link')
            order = ''.join(f'l.{col} DESC,' for col in ('is_primary','weight') if col in fields)
            query = """SELECT l.symbol,c.name,c.source FROM asset_concept_link l
                       JOIN concept c ON c.code=l.concept_code JOIN asset a ON a.symbol=l.symbol
                       WHERE a.market=:market AND c.source IN ('eastmoney','tonghuashun')"""
            query += _dated(db,'concept','c') + _dated(db,'asset_concept_link','l')
            for raw,theme,source in db.execute(query+' ORDER BY l.symbol,'+order+'c.code',params):
                if raw not in symbols or not isinstance(theme,str) or not theme.strip():
                    continue
                key = symbols[raw]
                if key not in details:
                    details[key] = dict(subindustry=None, themes=[])
                row = details[key]
                theme = theme.strip()
                if len(row['themes']) < 5 and theme not in row['themes']:
                    row['themes'].append(theme)
                    row.setdefault('theme_sources',{})[theme] = source
    return labels, details, has_industries


def freeze_classifications(folder, data, end):
    """Run after enrich, before forward_book.freeze. The private book owns this dated map."""
    market = data['market']
    if data['session_date'] != str(end):
        raise ValueError('sector session mismatch')
    labels = {} if market=='CN' else data.get('sector_map', {})
    details = {}
    has_industries = False
    path = folder.parent/'meta.db'
    if path.is_file():
        try:
            local, details, has_industries = _local_metadata(path, market, end)
            labels.update(local)
        except sqlite3.Error as exc:
            LOG.warning('Local sector data unavailable for %s (%s)', market, type(exc).__name__)
    for row in data['rows']:
        key = row['symbol']
        if key in labels:
            row['sector'],row['sector_source'],row['sector_asof'] = labels[key]
        elif market=='CN' and has_industries:
            # An older row can carry an arbitrary first match for conflicting primary labels.
            row.update(sector=None, sector_source=None, sector_asof=None)
        elif market=='CN' and row.get('sector') and row.get('sector_source')=='本地行业映射':
            labels[key] = [row['sector'], '本地行业映射', None]
    data['counts']['classified'] = sum(bool(r.get('sector')) for r in data['rows'])
    data.update(sector_map=labels, classifications=details)
