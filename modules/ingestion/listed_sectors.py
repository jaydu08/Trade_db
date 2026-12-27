"""Industry labels only. Keep prices, signal membership and weights independent of fund holdings."""
from datetime import date, datetime, timezone
import csv
import io
import json
import re

import requests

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
        if item['Asset Class']!='Equity' or item['Sector'] not in SECTORS:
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
        return 0 <= (end-date.fromisoformat(payload['asof'])).days <= 10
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


def apply_labels(data, source):
    end=date.fromisoformat(data['session_date'])
    for row in data['rows']:
        if row.get('sector') and not row.get('sector_source'):
            row['sector_source']='本地行业映射'
        if row.get('sector_source')=='本地行业映射':
            continue
        row.update(sector=None,sector_source=None,sector_asof=None)
        hits=[(payload['asof'],fund,payload['labels'][row['symbol']]) for fund,payload in source.items()
              if current(payload,end) and row['symbol'] in payload.get('labels',{})]
        if hits and len({hit[2] for hit in hits})==1 and hits[0][2]:
            asof,fund,label=max(hits)
            row.update(sector=label,sector_source='iShares '+fund,sector_asof=asof)
    data['counts']['classified']=sum(bool(r.get('sector')) for r in data['rows'])


def enrich(folder, data, end):
    market=data['market']
    funds={'CN':(), 'HK':('MCHI','EWH','IEMG'), 'US':('ITOT',)}[market]
    apply_labels(data,{fund:obtain(folder,fund,end) for fund in funds})
