"""Bounded Eastmoney unadjusted daily turnover for residual A/H quote gaps.

The exchange close in the existing panel is authoritative. Price times volume
is only a unit check and never a replacement for a missing cash observation.
"""
from collections import defaultdict
from datetime import date
import logging
import re
import time

import requests

from modules.ingestion import session_amounts as amounts
from modules.monitor.slow_trend import equity, sessions


LOG = logging.getLogger(__name__)
URL = 'https://push2his.eastmoney.com/api/qt/stock/kline/get'
MAX_REQUESTS = 8
BUDGET_SECONDS = 18
SPACING = .4


def _venue(market, symbol):
    if not isinstance(symbol,str) or not symbol.isascii() or not symbol.isdigit():
        return None
    if market=='CN':
        if re.fullmatch(r'(?:60\d{4}|68[89]\d{3})',symbol):
            return 1
        if re.fullmatch(r'(?:00|30)\d{4}',symbol):
            return 0
    # Restrict to five-digit local listings. Do not mix RMB counters, other
    # currency counters, warrants or leveraged/inverse products into HKD.
    if market=='HK' and len(symbol)==5 and symbol[0]=='0' and int(symbol)>0 and equity(symbol,'','HK'):
        return 116
    return None


def _parse(market, symbol, payload, wanted):
    venue = _venue(market,symbol)
    data = payload.get('data') if isinstance(payload,dict) else None
    if (venue is None or not isinstance(data,dict) or payload.get('rc',0)!=0
            or data.get('code')!=symbol or str(data.get('market'))!=str(venue)
            or not isinstance(data.get('klines'),list)):
        return {}
    if market=='HK':
        if str(data.get('currency','HKD')).upper()!='HKD':
            return {}
        if re.search(r'(-[RU]$|ETF|反向|两倍|基金)',str(data.get('name','')).strip(),re.I):
            return {}
    results, conflicts = {},set()
    for raw in data['klines']:
        try:
            stamp, opening, close, high, low, volume, amount = raw.split(',')
            day = date.fromisoformat(stamp)
            if day not in wanted:
                continue
            opening,close,high,low,volume,amount = map(float,(opening,close,high,low,volume,amount))
        except (ValueError,AttributeError,TypeError,OverflowError):
            continue
        if not all(amounts.valid(v) for v in (opening,close,high,low,volume,amount)):
            continue
        if not (amounts.same_close(close,wanted[day]) and low<=close<=high and low<=opening<=high):
            continue
        # f56 is in 100-share lots in mainland China and shares in Hong Kong.
        # Reject non-trading bars and out-of-range VWAP, including scale errors.
        shares = volume*100 if market=='CN' else volume
        tick = .01 if market=='CN' else .001
        if not (amounts.valid(shares) and low-tick <= amount/shares <= high+tick):
            continue
        quote = close,amount
        if day in results and results[day]!=quote:
            conflicts.add(day)
        results[day] = quote
    return {d:quote for d,quote in results.items() if d not in conflicts}


def _gaps(root,market,end,panel):
    window = set(sessions(market,end,30))
    gaps = {}
    for symbol,series in panel.items():
        if _venue(market,symbol) is None:
            continue
        wanted = {d:bar[0] for d,bar in series.items() if d in window
                  and amounts.valid(bar[0]) and not amounts.valid(bar[1])}
        if wanted:
            gaps[symbol] = wanted
    stored = amounts.lookup(root,market,window,set(gaps))
    for symbol,stamp in stored:
        gaps[symbol].pop(date.fromisoformat(stamp),None)
    return sorted(((s,v) for s,v in gaps.items() if v),
                  key=lambda item:(-len(item[1]),-max(item[1]).toordinal(),item[0]))


def refresh(root,market,end,panel,limit=8):
    """One scheduled pass. No further requests after an explicit denial or throttle."""
    stats = dict(requested=0,stored=0,missing_symbols=0,errors=0)
    if market not in ('CN','HK') or limit<=0:
        return stats
    todo = _gaps(root,market,end,panel)
    stats['missing_symbols'] = len(todo)
    rows = defaultdict(dict)
    deadline = time.monotonic()+BUDGET_SECONDS
    for symbol,wanted in todo[:min(limit,MAX_REQUESTS)]:
        if stats['requested']:
            time.sleep(SPACING)
        left = deadline-time.monotonic()
        if left < 1:
            break
        params = dict(secid=f'{_venue(market,symbol)}.{symbol}', klt=101, fqt=0,
                      end=end.strftime('%Y%m%d'), lmt=40, fields1='f1,f2,f3,f4,f5,f6',
                      fields2='f51,f52,f53,f54,f55,f56,f57')
        stats['requested'] += 1
        try:
            response = requests.get(URL,params=params,timeout=(min(2,left/3),min(4,left*2/3)),
                                    allow_redirects=False)
            if response.status_code in (401,403,429):
                stats['errors'] += 1
                LOG.warning('Stopping %s turnover fallback on HTTP %d',market,response.status_code)
                break
            response.raise_for_status()
            quotes = _parse(market,symbol,response.json(),wanted)
        except (ValueError,requests.RequestException) as exc:
            LOG.warning('%s turnover fallback unavailable (%s)',market,type(exc).__name__)
            stats['errors'] += 1
            continue
        if not quotes:
            stats['errors'] += 1
        for day,quote in quotes.items():
            rows[day][symbol] = quote
    for day,observations in sorted(rows.items(),reverse=True):
        stats['stored'] += amounts.store(root,market,day,observations,amounts.EM_SOURCE,full=False)
    return stats
