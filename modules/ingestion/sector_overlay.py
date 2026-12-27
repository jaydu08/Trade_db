"""Session-specific industry observations. No name matching or cross-listing joins."""
from collections import defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import json
import logging
import math
from pathlib import Path
import re
import time
from zoneinfo import ZoneInfo

import requests

from modules.ingestion.listed_sectors import HOLDINGS, SECTORS
from modules.ingestion.sector_sources import SOURCES, PATTERNS, KNOWN, catalog

LOG = logging.getLogger(__name__)
EM = 'Eastmoney industry (mapped)'
YF = 'Yahoo Finance equity sector'
VENUES = {'HK': (116,), 'US': (105, 106, 107)}
ZONES = {'HK': ZoneInfo('Asia/Hong_Kong'), 'US': ZoneInfo('America/New_York')}
US = {k:k for k in ('信息技术','公用事业','能源','房地产','金融','工业')}
US.update({'非日常生活消费品':'可选消费','日常消费品':'必选消费','医疗保健':'医疗健康',
           '原材料':'基础材料','通讯服务':'通信服务'})
# Do not infer sectors for categories spanning multiple peer groups, e.g.
# software services includes both platforms and enterprise software.
HK = {'半导体':'信息技术','药品及生物科技':'医疗健康','其他医疗保健':'医疗健康',
      '一般金属及矿石':'基础材料','黄金及贵金属':'基础材料','原材料':'基础材料',
      '电讯':'通信服务','专业零售':'可选消费','汽车':'可选消费','纺织及服饰':'可选消费',
      '银行':'金融','保险':'金融','其他金融':'金融','石油及天然气':'能源','煤炭':'能源',
      '农业产品':'必选消费','消费者主要零售商':'必选消费','地产':'房地产',
      '工用运输':'工业','公用事业':'公用事业'}
YF_LABELS = dict(SECTORS, Technology='信息技术', Healthcare='医疗健康',
                 **{'Financial Services':'金融','Consumer Cyclical':'可选消费',
                    'Consumer Defensive':'必选消费','Basic Materials':'基础材料'})
# Separate lines of preferred shares must not inherit the common-stock industry.
PREFERRED = {'STRC','STRD','STRF','STRK','NFEGP','SMCIP'}
# Funds may be labelled EQUITY by profile vendors. BNC changed business and NTES
# has conflicting vendor classifications. Neither should be scored as a peer.
REVIEW = PREFERRED | {'DXYZ','VCX','FETH','GUSH','MSOS','SILJ','BNC','NTES'}
NON_COMMON = re.compile(r'preferred|depositary shares|warrants?|优先股|倍做[多空]|基金|\b(?:ETF|ETN)\b',re.I)


def verified(m, source, asof, end):
    if m=='CN':
        return source=='本地行业映射'
    try:
        age=(end-date.fromisoformat(asof)).days
    except (TypeError,ValueError):
        return False
    funds=SOURCES[m] | {'iShares '+fund for fund in HOLDINGS[m]}
    return (source in funds and 0<=age<=10) or (source in (EM,YF) and age==0)


def _quotes(m, symbols, end, prices, rows, rounded=None):
    found=defaultdict(list)
    for row in rows:
        if row.get('f12') in symbols and row.get('f13') in VENUES[m]:
            found[row['f12']].append(row)
    result={}
    for s, items in found.items():
        if len(items)!=1:
            continue
        q=items[0]
        try:
            day=datetime.fromtimestamp(q['f124'],ZONES[m]).date()
            close=float(q['f2'])
        except (TypeError,ValueError,KeyError,OverflowError,OSError):
            continue
        if (day!=end or not 0<close<1e9 or NON_COMMON.search(str(q.get('f14','')))):
            continue
        if not math.isclose(close,prices[s],rel_tol=1e-7,abs_tol=.00001):
            # Only for classifying a listing. Never round to match cash turnover.
            if (m!='US' or rounded is None or
                    Decimal(str(close)).quantize(Decimal('.01'),rounding=ROUND_HALF_UP)!=Decimal(str(prices[s]))):
                continue
            rounded.add(s)
        result[s]=q.get('f100') or ''
    return result


def _industry(m, prices, end, deadline, rounded):
    keys=sorted(prices)
    batch=66//len(VENUES[m])
    result={}
    for i in range(0,len(keys),batch):
        if time.monotonic()>=deadline:
            break
        symbols=keys[i:i+batch]
        ids=','.join(f'{v}.{s}' for s in symbols for v in VENUES[m])
        try:
            response=requests.get('https://push2.eastmoney.com/api/qt/ulist.np/get',
                params={'secids':ids,'fltt':2,'fields':'f2,f12,f13,f14,f100,f124'},timeout=(3,5))
            response.raise_for_status()
            rows=(response.json().get('data') or {}).get('diff') or []
            result.update(_quotes(m,symbols,end,prices,rows,rounded))
        except (ValueError,TypeError,AttributeError,requests.RequestException) as exc:
            LOG.warning('Industry lookup stopped: %s',type(exc).__name__)
            break
        time.sleep(.25)
    return result


def _yahoo(m,s,rows):
    code=f'{int(s):04d}.HK' if m=='HK' else s.replace('.','-')
    venues=('HKG',) if m=='HK' else ('NMS','NGM','NCM','NYQ','ASE')
    verified=[r for r in rows if r.get('symbol')==code and r.get('exchange') in venues
              and r.get('isYahooFinance') is True and r.get('quoteType')=='EQUITY'
              and not NON_COMMON.search(str(r.get('longname','')))]
    return YF_LABELS.get(verified[0].get('sector')) if len(verified)==1 else None


def _supplement(m,prices,end,deadline):
    rounded=set()
    matched=_industry(m,prices,end,deadline,rounded)
    mapping=HK if m=='HK' else US
    labels={s:[mapping[raw],EM,str(end)] for s,raw in matched.items() if raw in mapping and s not in rounded}
    # Require the same listing to have a dated close match even for profile lookups.
    for s in sorted(set(matched)-labels.keys())[:40]:
        if time.monotonic()>=deadline:
            break
        code=f'{int(s):04d}.HK' if m=='HK' else s.replace('.','-')
        try:
            r=requests.get('https://query1.finance.yahoo.com/v1/finance/search',
                params={'q':code,'quotesCount':3,'newsCount':0},headers={'User-Agent':'Mozilla/5.0'},
                timeout=(3,4))
            r.raise_for_status()
            sector=_yahoo(m,s,r.json()['quotes'])
            if sector and (s not in rounded or mapping.get(matched[s])==sector):
                labels[s]=[sector,YF,str(end)]
        except (ValueError,KeyError,TypeError,AttributeError,requests.RequestException) as exc:
            LOG.warning('Profile lookup stopped: %s',type(exc).__name__)
            break
        time.sleep(.4)
    return labels


def _path(root,m,end):
    return Path(root)/'data'/'market_evidence'/f'{m}.{end}.sectors.json'


def _read_part(path,m,end,cutoff):
    try:
        payload=json.loads(path.read_text())
        if (payload['market']!=m or payload['session_date']!=str(end)
                or datetime.fromisoformat(payload['checked_at'])>(cutoff or datetime.now(timezone.utc))):
            return {}
        return {s:v for s,v in payload['labels'].items() if PATTERNS[m].fullmatch(s)
                and (m!='US' or s not in REVIEW) and len(v)==3 and v[0] in KNOWN and verified(m,v[1],v[2],end)}
    except (OSError,KeyError,ValueError,TypeError,AttributeError):
        return {}


def read(root,m,end,cutoff=None):
    if m not in VENUES:
        return {}
    path=_path(root,m,end)
    first=_read_part(path,m,end,cutoff)
    if not first:
        return {}
    return _read_part(path.with_suffix('.retry.json'),m,end,cutoff) | first


def due(root,m,end):
    path=_path(root,m,end)
    if not path.is_file():
        return True
    if path.with_suffix('.retry.json').is_file():
        return False
    try:
        cache=json.loads(path.read_text())
        age=datetime.now(timezone.utc)-datetime.fromisoformat(cache['checked_at'])
        return bool(cache['unresolved']) and age.total_seconds()>=1800
    except (OSError,KeyError,TypeError,ValueError):
        return False


def refresh(root,m,end,prices,primary):
    """Create an immutable supplement for this close, without rewriting a frozen ranking."""
    path=_path(root,m,end)
    if m not in VENUES:
        return {}
    first=read(root,m,end)
    if not due(root,m,end):
        return first
    retry=path.is_file()
    if retry:
        # Keep the first observation immutable, even after an upstream outage.
        path=path.with_suffix('.retry.json')
    conflicts=set()
    extra=catalog(m,end,Path(root)/'data'/'slow_trend',conflicts=conflicts,include_primary=True)
    wanted={s:p for s,p in prices.items() if PATTERNS[m].fullmatch(s) and p and p>0
            and not (m=='US' and s in REVIEW) and s not in primary and s not in conflicts and s not in first}
    labels={s:extra[s] for s in wanted if s in extra}
    pending={s:p for s,p in wanted.items() if s not in labels}
    labels.update(_supplement(m,pending,end,time.monotonic()+75))
    if labels or retry:
        path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
        tmp=path.with_suffix('.new')
        tmp.write_text(json.dumps(dict(market=m,session_date=str(end),labels=labels,
            checked_at=datetime.now(timezone.utc).isoformat(),conflicts=sorted(conflicts & prices.keys()),
            unresolved=sorted(wanted.keys()-labels.keys())),ensure_ascii=False,sort_keys=True))
        tmp.replace(path)
    return labels | first


def add_labels(rows,labels):
    for row in rows:
        if not row.get('sector') and row.get('symbol') in labels:
            row['sector'],row['sector_source'],row['sector_asof']=labels[row['symbol']]
