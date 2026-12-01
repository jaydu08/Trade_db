"""Independent ChiNext ETF close-implied ATM IV. Never splices the frozen QVIX series."""
import calendar
import hashlib
import io
import json
import math
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

VERSION = 'cyb-etf-atm30-close-1.0.0'
NAME = '创业板ETF ATM隐波30日（自算）'
SOURCE = 'SZSE-contracts+Sina-option-close'
LIMITATIONS = [
    '159915 ETF期权收盘推算，非399006指数期权，非原QVIX或全行权价VIX',
    '同一行权价认购/认沽推算远期，折现因子固定为1；两到期总方差插值至30自然日',
    '换月后最短期限若为31–35日，仅以该期限IV近似30日并逐日标注；超过35日不外推',
    '日收盘可能不同步，无可验证买卖价差与成交量；仅作日级观察，不是可成交报价',
    '新口径单独存储；不复用旧QVIX阈值、事件或历史胜率；未做收益回测',
]


def _json(path, value):
    from .runtime import atomic
    atomic(path, value)


def option_rows(text):
    start, end = text.find('('), text.rfind(')')
    if start < 0 or end <= start:
        raise ValueError('option JSONP schema changed')
    rows = json.loads(text[start + 1:end])
    if rows is None:
        raise ValueError('option provider returned null')
    if not isinstance(rows, list):
        raise ValueError('option history is not an array')
    result = {}
    for row in rows:
        day = date.fromisoformat(row['d']).isoformat()
        value = float(row['c'])
        if not math.isfinite(value) or value <= 0:
            continue
        if day in result:
            raise ValueError('duplicate option session')
        result[day] = value
    return result


def solve_term(spot, strike, call, put, days):
    if not all(math.isfinite(v) and v > 0 for v in (spot, strike, call, put, days)):
        raise ValueError('nonpositive option inputs')
    forward = strike + call - put
    if abs(forward / spot - 1) > .05:
        raise ValueError('call-put parity forward differs from ETF close by >5%')
    if not max(forward - strike, 0) < call < forward:
        raise ValueError('option outside no-arbitrage bounds')
    t = days / 365
    normal = lambda x: (1 + math.erf(x / math.sqrt(2))) / 2
    def price(sigma):
        st = sigma * math.sqrt(t)
        d1 = (math.log(forward / strike) + st * st / 2) / st
        return forward * normal(d1) - strike * normal(d1 - st)
    lo, hi = .000001, 5.
    if call >= price(hi):
        raise ValueError('IV solver upper bound exceeded')
    for _ in range(90):
        mid = (lo + hi) / 2
        if price(mid) < call: lo = mid
        else: hi = mid
    iv = (lo + hi) / 2
    if not .01 <= iv <= 3:
        raise ValueError('IV outside supported 1%-300% research range')
    return dict(days=days, strike=strike, call_close=call, put_close=put,
                forward=forward, iv_percent=iv * 100, repricing_residual=price(iv) - call)


def interpolate(terms):
    terms = sorted(terms, key=lambda t:t['days'])
    exact = next((v for v in terms if v['days'] == 30), None)
    if exact: return exact['iv_percent']
    lower = [v for v in terms if 1 <= v['days'] < 30]
    upper = [v for v in terms if 30 < v['days'] <= 190]
    if not lower or not upper:
        raise ValueError('no expiries bracket 30 calendar days (expiry-day contracts excluded)')
    a, b = lower[-1], upper[0]
    variance = ((a['iv_percent']/100)**2*a['days']*(b['days']-30)
                + (b['iv_percent']/100)**2*b['days']*(30-a['days']))/(b['days']-a['days'])
    return math.sqrt(variance/30)*100


class Collector:
    def __init__(self, store, now):
        self.store, self.now = store, now
        self.cache = store.root/'cyb_atm30_cache'
        self.cache.mkdir(parents=True, exist_ok=True)
        self.memo = {}

    def fetch(self, key, url, params=None, immutable=False):
        from .sources import response
        path = self.cache/(key+'.json')
        if path.exists():
            cached = json.loads(path.read_text())
            if immutable or (self.now-datetime.fromisoformat(cached['meta']['fetched_at'])).total_seconds() < 3600:
                return cached
        last = None
        for _ in range(2):
            try:
                headers={'User-Agent':'Mozilla/5.0','Referer':'https://www.sse.org.cn/' if url.startswith('https://www.sse.org.cn/') else 'https://stock.finance.sina.com.cn/'}
                r, meta = response(self.store, 'CYB-ATM30', url, params, headers=headers)
                meta['request_params']=params
                result = dict(text=r.text, meta=meta)
                if key.startswith('catalog-') or key == 'active':
                    df = pd.read_excel(io.BytesIO(r.content))
                    if not {'合约代码','合约编码'} <= set(df.columns): raise ValueError('SZSE catalogue schema changed')
                    result['records'] = df.fillna('').astype(str).to_dict('records')
                    if not any(re.fullmatch(r'159915[CP]\d{4}M\d+',v['合约代码']) for v in result['records']):
                        raise ValueError('no standard ChiNext contracts in exact-date catalogue')
                    result.pop('text')
                elif key.startswith('option-'):
                    result['prices'] = option_rows(r.text)
                    result.pop('text')
                _json(path, result)
                return result
            except Exception as exc: last = exc
        raise ValueError(f'{key}: {str(last)[:180]}')

    def spot(self):
        from akshare.stock.cons import hk_js_decode
        from py_mini_racer import MiniRacer
        data = self.fetch('etf', 'https://finance.sina.com.cn/realstock/company/sz159915/hisdata_klc2/klc_kl.js')
        encoded = re.search(r'=\s*"([^"]+)"', data['text'])
        if not encoded: raise ValueError('ETF history schema changed')
        ctx = MiniRacer(); ctx.eval(hk_js_decode)
        from .engine import expected_session
        cutoff = str(expected_session('CYB', self.now))
        rows = {str(v['date'])[:10]:float(v['close']) for v in ctx.call('d', encoded.group(1))
                if str(v['date'])[:10] <= cutoff and math.isfinite(float(v['close'])) and float(v['close']) > 0}
        return rows, data['meta']

    def expiry(self, month, spots):
        # Historical expiries follow SZSE's fourth Wednesday, postponed to a trading day.
        y, m = 2000+int(month[:2]), int(month[2:])
        wednesdays = [d for d in calendar.Calendar().itermonthdates(y,m) if d.month==m and d.weekday()==2]
        expiry = wednesdays[3]
        if expiry <= date.fromisoformat(max(spots)):
            for _ in range(15):
                if str(expiry) in spots: return str(expiry)
                expiry += timedelta(days=1)
            raise ValueError('historical expiry not present in ETF trading dates')
        if 'active' not in self.memo:
            self.memo['active'] = self.fetch('active','https://www.sse.org.cn/api/report/ShowReport',
                dict(SHOWTYPE='xlsx',CATALOGID='option_drhy',TABKEY='tab1',selectCflb='159915'))
        dates = {v['到期日'][:10] for v in self.memo['active']['records']
                 if re.fullmatch(r'159915[CP]'+month+r'M\d+',v['合约代码'])}
        if len(dates) != 1: raise ValueError('official future expiry missing or ambiguous')
        return dates.pop()

    def calculate(self, day, spots, spot_meta):
        catalog = self.fetch('catalog-'+day,'https://www.sse.org.cn/api/report/ShowReport',
            dict(SHOWTYPE='xlsx',CATALOGID='option_hyfxzb',TABKEY='tab1',txtSearchDate=day),
            immutable=day < str(self.now.astimezone(__import__('zoneinfo').ZoneInfo('Asia/Shanghai')).date()))
        pairs = {}
        for row in catalog['records']:
            match = re.fullmatch(r'159915([CP])(\d{4})M(\d+)', row['合约代码'])
            if not match: continue
            kind, month, strike = match.groups()
            pair=pairs.setdefault(month, {}).setdefault(int(strike)/1000, {})
            if kind in pair and pair[kind]!=row['合约编码']:
                raise ValueError('ambiguous standard contract identity')
            pair[kind] = row['合约编码']
        if not pairs: raise ValueError('official exact-date ChiNext catalogue empty')
        expiries = []
        for month in sorted(pairs):
            expiry = self.expiry(month, spots)
            days = (date.fromisoformat(expiry)-date.fromisoformat(day)).days
            if 1 <= days <= 190: expiries.append((days,month,expiry))
        lower = [t for t in expiries if t[0] <= 30]
        upper = [t for t in expiries if t[0] >= 30]
        if not upper: raise ValueError('eligible expiries have no >=30-day term')
        nearest_approximation = not lower and min(upper)[0]<=35
        if not lower and not nearest_approximation: raise ValueError('no 30-day bracket; nearest expiry exceeds 35 days')
        chosen = [min(upper)] if nearest_approximation else sorted(set([max(lower), min(upper)]))
        terms, refs = [], [spot_meta, catalog['meta']]
        for days, month, expiry in chosen:
            complete = {k:v for k,v in pairs[month].items() if set(v)=={'C','P'}}
            if not complete: raise ValueError('no standard same-strike C/P pair')
            strike = min(complete, key=lambda k:(abs(k-spots[day]),k))
            codes = complete[strike]; values = {}
            for kind, code in codes.items():
                key = 'option-'+code
                if key not in self.memo:
                    self.memo[key] = self.fetch(key,'https://stock.finance.sina.com.cn/futures/api/jsonp_v2.php//StockOptionDaylineService.getSymbolInfo',
                        dict(symbol='CON_OP_'+code))
                history = self.memo[key]
                if day not in history['prices']: raise ValueError(f'{code} has no exact-date positive close for {day}')
                values[kind] = history['prices'][day];refs.append(history['meta'])
            term = solve_term(spots[day],strike,values['C'],values['P'],days)
            term.update(expiry=expiry, call_code=codes['C'], put_code=codes['P']);terms.append(term)
        value=terms[0]['iv_percent'] if nearest_approximation else interpolate(terms)
        return dict(value=value,tenor_method='nearest_31_35d_flat_iv_approximation' if nearest_approximation else '30d_total_variance_interpolation',
                    underlying='159915', underlying_close=spots[day],terms=terms,
                    source_records=refs, unit='annualized volatility percent',model_version=VERSION)

    def collect(self, backfill=False, start=None):
        spots, meta = self.spot()
        from .engine import expected_session
        expected = str(expected_session('CYB',self.now))
        days = [d for d in sorted(spots) if d >= (start or '2025-11-01')] if backfill else sorted(spots)[-3:]
        old = self.store.series('CYB','iv_atm30'); successes, failures = {}, {}
        for day in days:
            if backfill and day in old: continue
            try:
                row = self.calculate(day,spots,meta)
                digest = hashlib.sha256(json.dumps(row,sort_keys=True).encode()).hexdigest()
                fetched=max(r['fetched_at'] for r in row['source_records'])
                provenance = dict(source=SOURCE,adapter_version=VERSION,fetched_at=fetched,
                    available_at=datetime.now(timezone.utc).isoformat(),data_hash=digest,
                    availability_basis='first collected; historical close does not prove historical publication time')
                self.store.merge('CYB','iv_atm30',{day:row},provenance);successes[day] = row['value']
            except Exception as exc: failures[day] = str(exc)[:240]
            if backfill:
                print(json.dumps(dict(session_date=day,quality='ok' if day in successes else 'missing',reason=failures.get(day))),flush=True)
        all_rows = self.store.series('CYB','iv_atm30')
        latest = max(all_rows,default=None)
        feed = dict(source=SOURCE,model_version=VERSION,last_attempt_at=self.now.isoformat(),
                    quality='ok' if expected in all_rows else 'missing' if not latest else 'stale',
                    latest_valid_session=latest,expected_session=expected,
                    last_error=None if expected in all_rows else failures.get(expected,'latest completed ETF/option close unavailable'),
                    coverage=dict(first=min(all_rows,default=None),last=latest,valid_sessions=len(all_rows)),
                    failure_count=len(failures),failures=failures,limitations=LIMITATIONS)
        self.store.feed('iv_atm30:CYB',feed)
        return feed


def view(store, session, prices):
    rows = store.series('CYB','iv_atm30'); current = rows.get(session)
    # Exact previous 252 price sessions, no forward fill and no combining with QVIX.
    prior_days = sorted(d for d in prices if d < session)[-252:]
    values = [rows[d]['value'] for d in prior_days if d in rows]
    ready = len(prior_days)==252 and len(values)>=math.ceil(252*.95) and (date.fromisoformat(session)-date.fromisoformat(prior_days[0])).days>=350
    percentile = sum(v<=current['value'] for v in values)/len(values) if current and ready else None
    threshold = float(pd.Series(values).quantile(.9)) if ready else None
    sessions=sorted(d for d in prices if d<=session)
    ret20=prices[session]['close']/prices[sessions[-21]]['close']-1 if len(sessions)>=21 else None
    state=bool(current['value']>=threshold and ret20<0) if current and ready and ret20 is not None else None
    return dict(name=NAME,source=SOURCE,model_version=VERSION,session_date=session,
                quality='ok' if current else 'missing',value=current['value'] if current else None,
                percentile_1y=percentile,q90_1y=threshold,history_quality='ok' if ready else 'insufficient_history',
                window=dict(basis='previous 252 completed CYB price sessions, excludes current',required=252,
                            valid=len(values),coverage=len(values)/252,start=prior_days[0] if prior_days else None,
                            end=prior_days[-1] if prior_days else None,minimum_valid=240),
                terms=current.get('terms',[]) if current else [],feed=store.feed('iv_atm30:CYB'),
                tenor_method=current.get('tenor_method') if current else None,
                fetched_at=current.get('fetched_at') if current else None,available_at=current.get('available_at') if current else None,
                source_records=current.get('source_records',[]) if current else [],
                pressure_state=state,pressure_label='新ATM隐波处于自身高位且指数20日下跌',ret20=ret20,
                new_event=None,eligible_for_realtime_event=False,legacy_comparable=False,backtest=None,limitations=LIMITATIONS)
