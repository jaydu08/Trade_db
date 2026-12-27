"""Cached macro and commodity dashboard. Refresh runs outside HTTP requests."""
import csv
import fcntl
import io
import json
import logging
import math
import os
import tempfile
import time
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlencode
from urllib.request import urlopen
from zoneinfo import ZoneInfo
from zipfile import ZipFile

LOG = logging.getLogger(__name__)
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SNAPSHOT_PATH = os.getenv('MACRO_DASHBOARD_SNAPSHOT', os.path.join(ROOT, 'data', 'macro_dashboard_snapshot.json'))
FRED_SERIES = {
    'DFEDTARU': ('联邦基金目标利率上限', '%', '政策'),
    'DGS2': ('美债 2Y', '%', '利率'),
    'DGS10': ('美债 10Y', '%', '利率'),
    'DFII10': ('美债 10Y 实际利率', '%', '利率'),
    'T10YIE': ('10Y 盈亏平衡通胀率', '%', '通胀预期'),
    'DTWEXBGS': ('广义美元指数', '指数', '美元'),
}
FUTURES = {
    'CL': ('NYMEX原油', 'WTI 原油', '美元/桶', '能源'),
    'OIL': ('布伦特原油', 'Brent 原油', '美元/桶', '能源'),
    'GC': ('COMEX黄金', 'COMEX 黄金', '美元/盎司', '贵金属'),
    'SI': ('COMEX白银', 'COMEX 白银', '美元/盎司', '贵金属'),
    'HG': ('COMEX铜', 'COMEX 铜', '美分/磅', '工业金属'),
}
GLOBAL_ASSETS = {
    'SOX': ('费城半导体', '美股板块', '指数', 'https://www.nasdaq.com/market-activity/index/sox'),
    'XBI': ('美国生物科技', '美股板块', 'ETF 代理', 'https://www.ssga.com/us/en/individual/etfs/state-street-spdr-sp-biotech-etf-xbi'),
    'IBB': ('美国生物医药', '美股板块', 'ETF 代理', 'https://www.ishares.com/us/products/239699/ishares-biotechnology-etf'),
    'EEM': ('新兴市场', '全球区域', 'ETF 代理', 'https://www.ishares.com/us/products/239637/ishares-msci-emerging-markets-etf'),
    'VNM': ('越南', '全球区域', 'ETF 代理', 'https://www.vaneck.com/us/en/investments/vietnam-etf-vnm/'),
    'EWZ': ('巴西', '全球区域', 'ETF 代理', 'https://www.ishares.com/us/products/239612/ishares-msci-brazil-capped-etf'),
    'INDA': ('印度', '全球区域', 'ETF 代理', 'https://www.ishares.com/us/products/239659/ishares-msci-india-etf'),
    'EWJ': ('日本', '全球区域', 'ETF 代理', 'https://www.ishares.com/us/products/239665/ishares-msci-japan-etf'),
    'KWEB': ('中国互联网', '全球区域', 'ETF 代理', 'https://kraneshares.com/etf/kweb/'),
    'XLE': ('美国能源股', '美股板块', 'ETF 代理', 'https://www.ssga.com/us/en/individual/etfs/state-street-energy-select-sector-spdr-etf-xle'),
}
from modules.monitor.global_etf_universe import EXTRA_GLOBAL_ASSETS, ASSET_META
GLOBAL_ASSETS.update(EXTRA_GLOBAL_ASSETS)


def calendar_changes(points, windows=(3, 7, 30)):
    """Nearest earlier daily close to each calendar-day anchor; no forward fill."""
    if not points:
        return {}
    ordered = sorted((day, finite(price)) for day, price in points)
    ordered = [(day, price) for day, price in ordered if price is not None and price > 0]
    if not ordered:
        return {}
    asof, latest = ordered[-1]
    result = {}
    for days in windows:
        if days == 1:
            result['1d'] = round((latest / ordered[-2][1] - 1) * 100, 2) if len(ordered) >= 2 else None
            continue
        target = asof - timedelta(days=days)
        past = next(((day, value) for day, value in reversed(ordered[:-1]) if day <= target), None)
        result[str(days) + 'd'] = round((latest / past[1] - 1) * 100, 2) if past and (target - past[0]).days <= 5 else None
    return result


def fetch_global_assets(now=None):
    """Third-party daily closes, not live prices or licensed index feeds."""
    import akshare as ak
    now = now or datetime.now(ZoneInfo('Asia/Shanghai'))
    old = {r['id']: r for r in read_snapshot().get('global_assets', [])}
    from modules.ingestion.tencent_quote import fetch_quotes, fetch_unadjusted_daily
    local_quotes = {}
    for market in ('CN', 'HK'):
        symbols = [meta['symbol'] for meta in ASSET_META.values() if meta['listing_market'] == market]
        local_quotes[market] = fetch_quotes(symbols, market)
    def one(entry):
        symbol, (name, group, kind, url) = entry
        meta = ASSET_META.get(symbol, dict(listing_market='US', currency='USD', symbol=symbol))
        market, code = meta['listing_market'], meta['symbol']
        source = '新浪 ' + market + ' 日线 / AkShare'
        try:
            try:
                if market == 'CN':
                    frame = ak.fund_etf_hist_sina(('sh' if code.startswith('5') else 'sz') + code)
                elif market == 'HK':
                    frame = ak.stock_hk_daily(code, adjust='')
                else:
                    frame = ak.index_us_stock_sina('.SOX') if symbol == 'SOX' else ak.stock_us_daily(code, adjust='')
                if frame is None or frame.empty:
                    raise ValueError('empty daily series')
                from datetime import date
                points = [(value.date() if hasattr(value, 'date') else date.fromisoformat(str(value)[:10]), close)
                          for value, close in zip(frame['date'], frame['close'])]
            except Exception:
                if market not in ('CN', 'HK'):
                    raise
                points = fetch_unadjusted_daily(code, market)
                source = '腾讯 ' + market + ' 未复权日线'
            points = [(value, finite(close)) for value, close in points if value]
            points = [(day, close) for day, close in points if close is not None and close > 0]
            zone = ZoneInfo('America/New_York') if market == 'US' else ZoneInfo('Asia/Shanghai')
            local = now.astimezone(zone)
            cutoff = (16, 20) if market in ('HK', 'US') else (15, 10)
            points = sorted({day: close for day, close in points
                             if day < local.date() or (day == local.date() and (local.hour, local.minute) >= cutoff)}.items())
            quote = local_quotes.get(market, {}).get(code)
            if market in ('CN', 'HK') and (local.hour, local.minute) >= cutoff and not quote:
                raise ValueError('cannot verify latest local completed session without a dated quote')
            if quote and (local.hour, local.minute) >= cutoff:
                expected = str(quote['timestamp'])[:10]
                if not points or points[-1][0].isoformat() < expected:
                    points = fetch_unadjusted_daily(code, market)
                    points = [(day, close) for day, close in points if day.isoformat() <= expected]
                    source = '腾讯 ' + market + ' 未复权日线（新浪日期落后回退）'
                if (not points or points[-1][0].isoformat() != expected or
                        abs(points[-1][1] / quote['price'] - 1) > .002):
                    raise ValueError('daily close/date disagrees with current completed quote')
            if len(points) < 20:
                raise ValueError('insufficient daily series')
            day, price = points[-1]
            return {'id': symbol, 'name': name, 'group': group, 'kind': kind,
                    'symbol': code, 'listing_market': market, 'currency': meta['currency'],
                    'value': price, 'asof': day.isoformat(), 'changes': calendar_changes(points, (1, 3, 7, 30)),
                    'previous_session': points[-2][0].isoformat(), 'day_change_definition': 'previous available completed trading session',
                    'price_adjustment': 'unadjusted close; excludes dividends',
                    'collection_quality': 'ok', 'missing_reason': None,
                    'observation_stale': (local.date() - day).days > 7,
                    'source': source, 'url': url}
        except Exception as exc:
            LOG.warning('Global asset %s unavailable: %s', symbol, exc)
            previous = old.get(symbol)
            return dict(previous, collection_quality='stale', missing_reason='latest source refresh failed') if previous else None
    with ThreadPoolExecutor(max_workers=5) as pool:
        result = [row for row in pool.map(one, GLOBAL_ASSETS.items()) if row]
    if len(result) < 6:
        raise ValueError('too few global index / ETF daily series')
    return result


def build_commodity_trends(bars, latest, windows=(3, 7, 30)):
    grouped = {}
    for bar in bars:
        if finite(bar.close) is None or bar.close <= 0:
            continue
        by_day = grouped.setdefault(bar.symbol, {})
        prior = by_day.get(bar.date)
        if prior is None or (bar.source == 'commodity' and prior.source != 'commodity'):
            by_day[bar.date] = bar
    result = {str(days) + 'd': [] for days in windows}
    from modules.monitor.commodity_scanner import CommodityScanner
    for symbol, by_day in grouped.items():
        points = sorted((day, row.close) for day, row in by_day.items())
        if not points or (latest - points[-1][0]).days > 5:
            continue
        current = by_day[points[-1][0]]
        changes = calendar_changes(points, windows)
        for days in windows:
            change = changes.get(str(days) + 'd')
            if change is None or change <= 0:
                continue
            result[str(days) + 'd'].append({'symbol': symbol, 'name': current.name,
                'category': CommodityScanner._determine_category(current.name),
                'price': current.close, 'change_pct': change, 'date': str(current.date),
                'source': current.source})
    for rows in result.values():
        rows.sort(key=lambda row: row['change_pct'], reverse=True)
    return result


def commodity_trends():
    from sqlmodel import select
    from core.db import get_ledger_session
    from domain.ledger.analytics import TrendDailyBar
    with get_ledger_session() as session:
        latest = session.exec(select(TrendDailyBar.date).where(TrendDailyBar.market == 'CF')
                              .order_by(TrendDailyBar.date.desc()).limit(1)).first()
        if not latest:
            return {}, None
        bars = session.exec(select(TrendDailyBar).where(TrendDailyBar.market == 'CF')
                            .where(TrendDailyBar.date >= latest - timedelta(days=40))
                            .where(TrendDailyBar.date <= latest)).all()
    return build_commodity_trends(bars, latest), str(latest)


def finite(value):
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError):
        return None


def read_snapshot():
    try:
        with open(SNAPSHOT_PATH, encoding='utf-8') as handle:
            result = json.load(handle)
            return result if isinstance(result, dict) else {}
    except (OSError, ValueError):
        return {}


def parse_fred_csv(raw):
    history = {key: [] for key in FRED_SERIES}
    for row in csv.DictReader(io.StringIO(raw)):
        day = row.get('observation_date') or row.get('DATE')
        if not day:
            continue
        for key in FRED_SERIES:
            value = finite(row.get(key))
            if value is not None:
                history[key].append((day, value))
    result = []
    for key, (name, unit, group) in FRED_SERIES.items():
        values = history[key]
        if not values:
            continue
        day, value = values[-1]
        previous = values[-2][1] if len(values) > 1 else None
        result.append({'id': key, 'name': name, 'unit': unit, 'group': group,
                       'value': value, 'change': round(value - previous, 4) if previous is not None else None,
                       'asof': day, 'source': 'FRED / 原始发布机构',
                       'url': 'https://fred.stlouisfed.org/series/' + key})
        if key in {'DGS2','DGS10','DFII10'}:
            from modules.ingestion.treasury_curve import windows
            from datetime import date
            result[-1]['yield_windows']=windows({date.fromisoformat(d):v for d,v in values[-40:]},date.fromisoformat(day))
    return result


def fetch_fred():
    """Keep FRED as the general feed; recover Treasury rates from the original publisher."""
    from modules.ingestion.official_rates import fetch_official_rates,merge_rates,expected_observation
    rows=[];failure=None
    try:rows=_fetch_fred_only()
    except Exception as exc:failure=exc
    required={'DGS2','DGS10','DFII10'};expected=str(expected_observation(datetime.now(ZoneInfo('Asia/Shanghai'))))
    latest={r['id']:r.get('asof','') for r in rows}
    if not failure and any(latest.get(key,'')<expected for key in required):
        try:
            from modules.ingestion.treasury_curve import fetch_treasury
            return merge_rates(rows,fetch_treasury(datetime.now(ZoneInfo('UTC')),rows))
        except Exception as exc:
            LOG.warning('Treasury XML not ready (%s), checking H.15',type(exc).__name__)
    if failure or any(latest.get(key,'')<expected for key in required):
        try:
            official=fetch_official_rates(ROOT)
            for row in official:row['fallback_reason']=str(failure)[:160] if failure else 'FRED daily yields absent or lag expected release'
            rows=merge_rates(rows,official)
        except Exception:
            if not rows:
                from modules.ingestion.treasury_curve import fetch_treasury
                return fetch_treasury(datetime.now(ZoneInfo('UTC')),[])
        if failure and any(r.get('asof','')<expected for r in rows if r['id'] in required):
            try:
                from modules.ingestion.treasury_curve import fetch_treasury
                rows=merge_rates(rows,fetch_treasury(datetime.now(ZoneInfo('UTC')),rows))
            except Exception as exc:
                LOG.warning('Treasury XML not ready (%s), retaining dated H.15',type(exc).__name__)
    if not rows:raise ValueError('FRED and official daily-rate source unavailable')
    return rows


def _fetch_fred_only():
    query = urlencode({'id': ','.join(FRED_SERIES)})
    with urlopen('https://fred.stlouisfed.org/graph/fredgraph.csv?' + query, timeout=20) as response:
        raw = response.read(4_000_001)
    if len(raw) > 4_000_000:
        raise ValueError('FRED CSV exceeds size limit')
    result = parse_fred_response(raw)
    if len(result) < 4:
        raise ValueError('too few FRED series')
    checked=datetime.now(ZoneInfo('UTC')).isoformat()
    for row in result:row['source_checked_at']=checked
    return result


def parse_fred_response(raw):
    """FRED may ZIP different calendars into separate CSVs for one request."""
    if raw.startswith(b'PK'):
        with ZipFile(io.BytesIO(raw)) as archive:
            result = []
            for info in archive.infolist():
                if info.filename.endswith('.csv') and info.file_size <= 2_000_000:
                    result.extend(parse_fred_csv(archive.read(info).decode('utf-8-sig')))
            return result
    return parse_fred_csv(raw.decode('utf-8-sig'))


def parse_futures_frame(frame):
    by_name = {str(row.get('名称', '')).strip(): row for _, row in frame.iterrows()}
    result = []
    for key, (source_name, name, unit, group) in FUTURES.items():
        row = by_name.get(source_name)
        if row is None:
            continue
        value = finite(row.get('最新价'))
        if value is None or value <= 0:
            continue
        day = str(row.get('日期', '')).strip()
        clock = str(row.get('行情时间', '')).strip()
        try:
            asof = datetime.fromisoformat(day + 'T' + clock).replace(tzinfo=ZoneInfo('Asia/Shanghai')).isoformat()
        except ValueError:
            asof = ''
        result.append({'id': key, 'name': name, 'unit': unit, 'group': group,
                       'value': value, 'change_pct': finite(row.get('涨跌幅')),
                       'asof': asof, 'source': '新浪外盘期货 / AkShare',
                       'url': 'https://finance.sina.com.cn/money/future/hf.html'})
    return result


def fetch_futures():
    from modules.ingestion.commodity_quote import fetch_quotes
    return fetch_quotes()


def refresh_snapshot(force=False, now=None):
    """Keep each successful feed if the other fails; never overwrite it with empties."""
    now = now or time.time()
    snapshot = read_snapshot()
    errors = {}
    for key, ttl, fetcher in [('macro', 6 * 3600, fetch_fred),
                              ('futures', 15 * 60, fetch_futures),
                              ('global_assets', 6 * 3600, fetch_global_assets)]:
        if key == 'global_assets' and any(r.get('collection_quality') == 'stale' for r in snapshot.get(key, [])):
            ttl = 900
        post_close_due = key == 'global_assets' and global_post_close_due(snapshot, now)
        if not force and not post_close_due and snapshot.get(key) and now - snapshot.get(key + '_checked_at', 0) < ttl:
            continue
        try:
            fresh=fetcher()
            if key=='macro':
                from modules.ingestion.official_rates import merge_rates
                fresh=merge_rates(snapshot.get('macro',[]),fresh,snapshot.get('macro_checked_at'))
            snapshot[key] = fresh
            snapshot[key + '_checked_at'] = now
        except Exception as exc:
            errors[key] = str(exc)[:180]
            LOG.warning('Macro dashboard %s refresh failed: %s', key, exc)
    from modules.monitor.market_activity import (fetch_binance, fetch_dex,
                                                  fetch_sentiment, update_crypto_history)
    activity = snapshot.setdefault('crypto_activity', {})
    for key, ttl, fetcher in [('spot', 3600, lambda: fetch_binance(False)),
                              ('perp', 3600, lambda: fetch_binance(True)),
                              ('dex', 1800, fetch_dex),
                              ('sentiment', 6 * 3600, fetch_sentiment)]:
        old = activity.get(key, {})
        if not force and old and now - old.get('checked_at', 0) < ttl:
            continue
        try:
            activity[key] = {**fetcher(), 'checked_at': now}
        except Exception as exc:
            errors['crypto_' + key] = str(exc)[:180]
            LOG.warning('Crypto activity %s refresh failed: %s', key, exc)
    update_crypto_history(snapshot, now)
    snapshot['errors'] = errors
    snapshot['refreshed_at'] = now
    return store_snapshot(snapshot)


def store_snapshot(snapshot, path=None):
    """Atomic shared writer; a slower refresh must not overwrite a newer feed."""
    path = path or SNAPSHOT_PATH
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path+'.lock','a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        try:
            with open(path,encoding='utf-8') as handle:
                current = json.load(handle)
        except (OSError,ValueError):
            current = {}
        for key in ('macro','futures','global_assets'):
            if current.get(key+'_checked_at',0) > snapshot.get(key+'_checked_at',0):
                snapshot[key] = current[key]
                snapshot[key+'_checked_at'] = current[key+'_checked_at']
                errors = snapshot.setdefault('errors',{})
                if key not in current.get('errors',{}):
                    errors.pop(key,None)
        snapshot['refreshed_at'] = max(snapshot.get('refreshed_at',0),current.get('refreshed_at',0))
        for key,entry in current.get('crypto_activity',{}).items():
            if entry.get('checked_at',0)>snapshot.get('crypto_activity',{}).get(key,{}).get('checked_at',0):
                snapshot.setdefault('crypto_activity',{})[key] = entry
        fd, tmp_path = tempfile.mkstemp(prefix='.macro_dashboard_', dir=os.path.dirname(path))
        try:
            with os.fdopen(fd,'w',encoding='utf-8') as handle:
                json.dump(snapshot,handle,ensure_ascii=False,allow_nan=False)
            os.replace(tmp_path,path)
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
    return snapshot


def refresh_futures_snapshot(path=None):
    """Prepare only commodities before Agent freeze, leaving other feeds intact."""
    path = str(path or SNAPSHOT_PATH)
    try:
        with open(path,encoding='utf-8') as handle:
            snapshot = json.load(handle)
    except (OSError,ValueError):
        snapshot = {}
    try:
        rows = fetch_futures()
        snapshot['futures'] = rows
        snapshot['futures_checked_at'] = max(datetime.fromisoformat(r['source_checked_at']).timestamp() for r in rows)
        snapshot.setdefault('errors',{}).pop('futures',None)
    except Exception as exc:
        snapshot.setdefault('errors',{})['futures'] = type(exc).__name__+': '+str(exc)[:160]
        LOG.warning('Commodity pre-publication refresh failed: %s',type(exc).__name__)
    snapshot['futures_last_attempt_at'] = time.time()
    return store_snapshot(snapshot,path)


def global_post_close_due(snapshot, now):
    """One refresh after each listing market closes, even inside the six-hour TTL."""
    checked = finite(snapshot.get('global_assets_checked_at')) or 0
    for market, zone_name, hour, minute in [('CN', 'Asia/Shanghai', 15, 10),
                                          ('HK', 'Asia/Shanghai', 16, 20),
                                          ('US', 'America/New_York', 16, 20)]:
        local = datetime.fromtimestamp(now, ZoneInfo(zone_name))
        close = local.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if local.weekday() < 5 and local >= close and checked < close.timestamp():
            return True
    return False


def commodity_movers():
    """Read existing CF daily bars; this is not a live full-universe futures feed."""
    from sqlmodel import select
    from core.db import get_ledger_session
    from domain.ledger.analytics import TrendDailyBar
    from modules.monitor.commodity_scanner import CommodityScanner

    with get_ledger_session() as session:
        latest = session.exec(select(TrendDailyBar.date).where(TrendDailyBar.market == 'CF')
                              .order_by(TrendDailyBar.date.desc()).limit(1)).first()
        if not latest:
            return [], None
        bars = session.exec(select(TrendDailyBar).where(TrendDailyBar.market == 'CF')
                            .where(TrendDailyBar.date == latest)).all()
    result = []
    for bar in bars:
        if not bar.open or bar.open <= 0 or not bar.close or bar.close <= 0:
            continue
        change = (bar.close / bar.open - 1) * 100
        if not math.isfinite(change) or abs(change) < 1.5:
            continue
        result.append({'symbol': bar.symbol, 'name': bar.name,
                       'category': CommodityScanner._determine_category(bar.name),
                       'price': bar.close, 'change_pct': round(change, 2),
                       'date': str(bar.date), 'source': bar.source,
                       'from_daily_monitor': bar.source == 'commodity'})
    result.sort(key=lambda row: (row['from_daily_monitor'], abs(row['change_pct'])), reverse=True)
    return result[:20], str(latest)


def get_dashboard():
    snapshot = read_snapshot()
    from modules.ingestion.official_rates import expected_observation
    expected = str(expected_observation(datetime.now(ZoneInfo('Asia/Shanghai'))))
    for row in snapshot.get('macro', []):
        if row.get('id') in ('DGS2','DGS10','DFII10'):
            row['expected_observation_date'] = expected
            row['stale'] = row.get('value') is None or str(row.get('asof'))[:10] != expected
    from modules.monitor.market_activity import stock_dashboard, crypto_dashboard
    try:
        movers, mover_date = commodity_movers()
    except Exception:
        LOG.exception('Commodity movers unavailable')
        movers, mover_date = [], None
    try:
        trends, trend_date = commodity_trends()
    except Exception:
        LOG.exception('Commodity trends unavailable')
        trends, trend_date = {}, None
    from modules.quant.export import snapshot as quant_snapshot
    return {'quant': quant_snapshot(ROOT,datetime.now(ZoneInfo('Asia/Shanghai'))), 'macro': snapshot.get('macro', []), 'futures': snapshot.get('futures', []),
            'global_assets': snapshot.get('global_assets', []),
            'global_assets_checked_at': snapshot.get('global_assets_checked_at'),
            'commodity_trends': trends, 'commodity_trend_date': trend_date,
            'stock_activity': stock_dashboard(), 'crypto_activity': crypto_dashboard(snapshot),
            'macro_checked_at': snapshot.get('macro_checked_at'),
            'futures_checked_at': snapshot.get('futures_checked_at'),
            'errors': snapshot.get('errors', {}), 'movers': movers,
            'mover_date': mover_date, 'asof': time.time(),
            'notes': ['日度宏观指标与期货报价更新频率不同；请以各项时间戳为准。',
                      '国内商品异动取现有 CF 趋势日线，非全市场实时期货排名。']}


if __name__ == '__main__':
    result = refresh_snapshot(force=True)
    print('macro:', len(result.get('macro', [])), 'futures:', len(result.get('futures', [])),
          'errors:', result.get('errors', {}))
