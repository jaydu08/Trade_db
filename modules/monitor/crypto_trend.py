"""Read-only Trend views over alpha_news public market/security evidence."""
import json
import math
from urllib.parse import urlsplit
import os
import re
import sqlite3
import time
import threading
import logging
from pathlib import Path
import tempfile
from collections import Counter
from datetime import datetime

import requests

DB_PATH = os.getenv('CRYPTO_TREND_DB', '/root/alpha_news/data/crypto_trend.sqlite')
ALPHA_ROOT = os.getenv('ALPHA_NEWS_ROOT', '/root/alpha_news')
PERIODS = {'12h': 12 * 3600, '24h': 86400, '3d': 3 * 86400, '7d': 7 * 86400, '30d': 30 * 86400}
ONCHAIN_SORTS = {'period_change', 'price', 'volume_24h', 'liquidity', 'market_cap', 'fdv', 'age_hours', 'updated'}
ONCHAIN_DISPLAY_LIMIT = 10
ONCHAIN_MIN_LIQUIDITY = float(os.getenv('ONCHAIN_TREND_MIN_LIQUIDITY_USD', '50000'))
ONCHAIN_MIN_VOLUME_24H = float(os.getenv('ONCHAIN_TREND_MIN_VOLUME_24H_USD', '50000'))
ONCHAIN_MIN_RISE = {'24h': 5.0, '3d': 10.0, '7d': 15.0, '30d': 25.0}
ONCHAIN_MAX_RISE = 1000.0  # likely rebases, decimal changes, or pool-price discontinuities
_identity_lock = threading.Lock()
_identity_cache = {'until': 0, 'addresses': {}}
_PLATFORMS = {'ethereum': 'ethereum', 'bsc': 'binance-smart-chain',
              'base': 'base', 'solana': 'solana'}


_DIRECTORY = Path(__file__).resolve().parents[2] / 'data/market_evidence/coingecko-platforms.json'
_LOG = logging.getLogger(__name__)


def _restore_directory(path, now):
    try:
        doc = json.loads(path.read_bytes())
        ts, rows = doc['checked'], doc['addresses']
        if (not 0 <= now - ts < 86400 or not isinstance(rows, dict) or not rows
                or not all(isinstance(k, str) and k.partition(':')[0] in _PLATFORMS
                           and isinstance(v, str) for k, v in rows.items())):
            return {}
        return dict(until=ts+43200, valid_to=ts+86400, addresses=rows)
    except (OSError, TypeError, ValueError, KeyError):
        return {}


def _save_directory(path, now, rows):
    path.parent.mkdir(exist_ok=True, parents=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        out.write(json.dumps(dict(checked=now, addresses=rows)).encode())
    os.replace(out.name, path)


_identity_cache.update(_restore_directory(_DIRECTORY, time.time()))


def _refresh_identities():
    try:
        response = requests.get('https://api.coingecko.com/api/v3/coins/list',
                                params={'include_platform': 'true'}, timeout=10)
        response.raise_for_status()
        mapping = {}
        for coin in response.json():
            coin_id = coin.get('id')
            for chain, platform in _PLATFORMS.items():
                address = (coin.get('platforms') or {}).get(platform)
                if coin_id and address:
                    key = chain + ':' + (address.lower() if address.startswith('0x') else address)
                    # Conflicting identities must never merge unrelated contracts.
                    mapping[key] = coin_id if mapping.get(key, coin_id) == coin_id else ''
        if not mapping:
            raise ValueError('Empty project directory')
        now = time.time()
        _identity_cache.update(until=now + 12 * 3600, valid_to=now + 86400, addresses=mapping)
        try:
            _save_directory(_DIRECTORY, now, mapping)
        except OSError:
            _LOG.warning('CoinGecko directory could not be persisted')
    except (requests.RequestException, ValueError, TypeError, AttributeError) as exc:
        _LOG.warning('CoinGecko directory refresh failed: %s', type(exc).__name__)
        _identity_cache['until'] = time.time() + 900
    finally:
        _identity_lock.release()


def project_identities(now=None):
    """Never wait on a remote directory during an API request."""
    now = now or time.time()
    if now >= _identity_cache['until'] and _identity_lock.acquire(blocking=False):
        if now >= _identity_cache['until']:
            threading.Thread(target=_refresh_identities, daemon=True, name='crypto-identities').start()
        else:
            _identity_lock.release()
    return _identity_cache['addresses'] if now < _identity_cache.get('valid_to', 0) else {}


def fresh(ts, now, ttl):
    return isinstance(ts, (int, float)) and 0 <= now - ts <= ttl


def safe_link(value):
    try:
        url = urlsplit(value) if isinstance(value, str) else None
        return value if url and url.scheme in ('http', 'https') and url.hostname and not url.username else None
    except ValueError:
        return None


def attach_oi(item, now, seconds):
    """Use dated quantities, not estimated USD notional. Binance samples every 2h."""
    rows = item.pop('oi_history', []) or []
    item['oi_change_percent'] = None
    if item.get('market') != 'futures':
        return
    points = {r['ts']: r.get('quantity') for r in rows
              if isinstance(r.get('ts'), (float,int)) and math.isfinite(r['ts'])}
    end = max(points, default=None)
    item['oi_asof'] = end
    # Allow 2h sampling, 30min refresh and up to one 15min collection interval.
    if not fresh(end, now, 9900):
        item.update(oi_quantity=None, oi_notional=None, oi_status='stale' if points else 'missing')
        return
    base = end - seconds
    x, y = points.get(base), points.get(end)
    if not all(isinstance(v, (float,int)) and math.isfinite(v) and v > 0 for v in (x,y)):
        item['oi_status'] = 'incomplete'
        return
    item.update(oi_change_percent=(y / x - 1) * 100, oi_baseline_at=base, oi_status='ok')


def read_json(path):
    try:
        with open(path, encoding='utf-8') as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return {}


def period_return(db, item, seconds):
    target = item['updated'] - seconds
    source = 'dex:' + item.get('pair', '') if item['market'] == 'onchain' else 'binance'
    row = db.execute('SELECT ts,price FROM bars WHERE id=? AND source=? AND ts BETWEEN ? AND ? ORDER BY ts DESC LIMIT 1',
                     (item['id'], source, target - 3700, target)).fetchone()
    if row and 0 <= target - row['ts'] <= 3700 and row['price'] > 0 and item.get('price'):
        return (item['price'] / row['price'] - 1) * 100, row['ts'], 'hourly_or_sampled_history'
    if item['market'] == 'onchain' and seconds == 86400 and item.get('provider_change_24h') is not None:
        return item['provider_change_24h'], None, 'DexScreener 24h'
    return None, None, 'insufficient_history'


def onchain_hourly_return(db, item, seconds, now):
    """Stable previous-complete-hour comparison on the same pricing pool."""
    asof = int(now // 3600) * 3600 - 3600
    source = 'dex:' + item.get('pair', '')
    def bar_at(target):
        row = db.execute('SELECT ts,price FROM bars WHERE id=? AND source=? AND ts BETWEEN ? AND ? '
                         'ORDER BY ts DESC LIMIT 1', (item['id'], source, target - 3600, target)).fetchone()
        return row if row and 0 <= target - row['ts'] <= 3600 and row['price'] > 0 else None
    current, baseline = bar_at(asof), bar_at(asof - seconds)
    if current and baseline:
        return (current['price'] / baseline['price'] - 1) * 100, baseline['ts'], 'fixed_hour_history', current['ts']
    return None, None, 'insufficient_fixed_hour_history', asof


def effective_security(payload, pair, now):
    result = dict(payload) if payload else {'status': 'unknown', 'label': '待核验', 'reasons': ['尚未完成检测']}
    expiry = result.get('expires_at')
    if result.get('status') == 'pass' and (
        not isinstance(expiry, (int, float)) or not math.isfinite(expiry) or expiry <= now
        or not pair or result.get('pair') != pair
    ):
        result.update(status='unknown', label='检测已过期/定价池变化', allow_push=False,
                      reasons=['需重新检测；旧结果不能作为当前通过依据'])
    result.pop('evidence', None)
    return result


def trading_pool_age_hours(created_at, now):
    """Mirror the TG pool-age clock; do not imply contract deployment time."""
    try:
        created = datetime.fromisoformat(str(created_at).replace('Z', '+00:00')).timestamp()
        return round((now - created) / 3600, 1) if 0 < created <= now else None
    except (TypeError, ValueError, OverflowError):
        return None


def english_dominant(text):
    raw = str(text or '')
    latin = len(re.findall(r'[A-Za-z]', raw))
    han = len(re.findall(r'[\u4e00-\u9fff]', raw))
    return (latin >= 12 and han == 0) or (latin >= 25 and latin > han * 4)


def get_crypto_trend(market='spot', period='12h', risk='pass', query='', pushed_only=False,
                     chain='all', sort_by='period_change', sort_dir='desc', asset_group='crypto'):
    if market not in ('spot', 'futures', 'onchain'):
        raise ValueError('invalid market')
    allowed = ('24h', '3d', '7d', '30d') if market == 'onchain' else ('12h', '3d', '7d', '30d')
    if asset_group not in ('crypto', 'securities', 'macro', 'unknown', 'all'):
        raise ValueError('invalid asset group')
    if (period not in allowed or risk not in ('visible', 'pass', 'needs_review', 'review', 'unknown', 'blocked', 'all')
            or sort_by not in ONCHAIN_SORTS or sort_dir not in ('asc', 'desc')):
        raise ValueError('invalid period or risk')
    now = time.time()
    if not os.path.exists(DB_PATH):
        return {'items': [], 'available_chains': [], 'health': {},
                'warning': '采集器正在初始化', 'asof': now, 'counts': {}}
    identities = project_identities(now) if market == 'onchain' else {}
    db = sqlite3.connect('file:' + DB_PATH + '?mode=ro', uri=True, timeout=5)
    db.row_factory = sqlite3.Row
    try:
        # Keep all local reads on one SQLite snapshot during a worker commit.
        db.execute('BEGIN')
        health = {r['component']: dict(json.loads(r['payload']), updated=r['updated'],
                                      stale=not fresh(r['updated'], now, 900))
                  for r in db.execute('SELECT * FROM health')}
        # Expose coverage totals, not per-address monitoring diagnostics.
        health.get('tg_quotes', {}).pop('missing', None)
        state = read_json(os.path.join(ALPHA_ROOT, 'data/bn_monitor_v2_state.json')) if market != 'onchain' else {}
        push_data = read_json(os.path.join(ALPHA_ROOT, 'data/dex_stat/dex_push_records.json')) if market == 'onchain' else {}
        # Existing DEX records are displayed only when an exact chain/address match exists.
        pushes = {}
        def visit(value):
            if isinstance(value, list):
                for v in value:
                    visit(v)
            elif isinstance(value, dict):
                chain = value.get('chain')
                address = value.get('address') or value.get('token_address') or value.get('ca')
                if chain and address:
                    key = str(chain).lower() + ':' + (address.lower() if address.startswith('0x') else address)
                    pushes[key] = value
                else:
                    for v in value.values():
                        if isinstance(v, (dict, list)):
                            visit(v)
        visit(push_data)
        selected = health.get(market, {}).get('selected_symbols')
        if market == 'onchain':
            source_rows = db.execute('SELECT a.payload,s.payload AS security FROM assets a LEFT JOIN security s ON a.id=s.id WHERE a.market=?', (market,))
        elif isinstance(selected, list):
            # Match the collector's exact market:symbol ID, not just a ticker.
            ids = [market + ':' + symbol for symbol in selected]
            placeholders = ','.join('?' for _ in ids)
            source_rows = db.execute(f'SELECT payload,NULL AS security FROM assets WHERE market=? AND id IN ({placeholders})', [market,*ids])
        else:
            source_rows = db.execute('SELECT payload,NULL AS security FROM assets WHERE market=?', (market,))
        rows, all_items = [], []
        for row in source_rows:
            item = json.loads(row['payload'])
            rows.append(row['security'])
            all_items.append(item)
        if market == 'onchain':
            for item in all_items:
                item['project_id'] = identities.get(item['id'], '')
        available_chains = sorted({item.get('chain') for item in all_items if item.get('chain')}) if market == 'onchain' else []
        benchmark = None
        if market != 'onchain':
            changes = []
            for symbol in ('BTCUSDT', 'ETHUSDT'):
                base = next((item for item in all_items if item['symbol'] == symbol), None)
                if base and fresh(base['updated'], now, 900):
                    change = period_return(db, base, PERIODS[period])[0]
                    if change is not None:
                        changes.append(change)
            if len(changes) == 2:
                benchmark = sum(changes) / 2
        names = Counter(i.get('symbol', '').casefold() for i in all_items)
        global_inventory_counts = Counter()
        inventory_counts = Counter()
        history_counts = Counter()
        counts = Counter()
        quality_counts = Counter()
        items = []
        coverage = Counter()
        for row, item in zip(rows, all_items):
            if market != 'onchain' and asset_group != 'all' and item.get('asset_group', 'crypto') != asset_group:
                continue
            security = effective_security(json.loads(row) if row else None,
                                          item.get('pair', ''), now)
            if market == 'onchain':
                global_inventory_counts[security['status']] += 1
                if chain != 'all' and item.get('chain') != chain:
                    continue
                inventory_counts[security['status']] += 1
            if query and query.casefold() not in ' '.join(str(item.get(k, '')) for k in ('symbol', 'name', 'address', 'narrative')).casefold():
                continue
            if not fresh(item.get('updated'), now, 900):
                coverage['stale'] += 1
                continue
            if not item.get('price') or item['price'] <= 0 or not math.isfinite(item['price']):
                coverage['invalid_price'] += 1
                continue
            item['security'] = security if market == 'onchain' else None
            if market == 'onchain' and english_dominant(item.get('narrative')):
                item['narrative'] = '该合约的公开项目资料为英文，中文摘要整理中；暂不据此推断项目背景。'
                item['narrative_source'] = '原始资料：' + str(item.get('narrative_source') or '公开元数据')
            item['same_name_count'] = names[item.get('symbol', '').casefold()] if market == 'onchain' else 1
            alert = state.get('relative:' + item['symbol'], {}) if market != 'onchain' else {}
            item['last_alert_at'] = alert.get('last_alert_at')
            item['has_alert'] = bool(alert.get('last_alert_at')) if market != 'onchain' else item['id'] in pushes
            item['alert_note'] = '现货/合约共振告警' if market != 'onchain' and item['has_alert'] else ''
            if pushed_only and not item['has_alert']:
                continue
            if market == 'onchain' and period == '24h':
                value, baseline, source, snapshot_at = onchain_hourly_return(db, item, PERIODS[period], now)
                item['snapshot_at'] = snapshot_at
            else:
                value, baseline, source = period_return(db, item, PERIODS[period])
            item.update(period_change=value, baseline_at=baseline, return_source=source,
                        stale=now - item['updated'] > 900, oi_change_percent=None,
                        relative_change_percent=(value - benchmark if value is not None and benchmark is not None and item.get('asset_group', 'crypto') == 'crypto' else None))
            if market == 'onchain':
                for key in ('website', 'twitter'):
                    item[key] = safe_link(item.get(key))
                item['age_hours'] = trading_pool_age_hours(item.get('pair_created_at'), now)
            if market != 'onchain':
                if not fresh(item.get('depth_updated'), now, 3600):
                    item['depth_impact_percent'] = None
                if not fresh(item.get('volume_ratio_updated'), now, 7200):
                    item['hourly_volume_ratio'] = None
            if value is None or not math.isfinite(value):
                coverage['incomplete'] += 1
                continue
            coverage['calculated'] += 1
            if market == 'onchain':
                history_counts[security['status']] += 1
            if value <= 0:
                coverage['non_rising'] += 1
                continue
            item['history_available'] = True
            if market == 'futures':
                attach_oi(item, now, PERIODS[period])
            if market == 'onchain':
                counts[security['status']] += 1
                if (item.get('liquidity') or 0) >= ONCHAIN_MIN_LIQUIDITY and (item.get('volume_24h') or 0) >= ONCHAIN_MIN_VOLUME_24H:
                    quality_counts[security['status']] += 1
            if market == 'onchain' and risk == 'visible' and security['status'] == 'blocked':
                continue
            if market == 'onchain' and risk not in ('all', 'needs_review', 'visible') and security['status'] != risk:
                continue
            if market == 'onchain' and risk == 'needs_review' and security['status'] not in ('review', 'unknown'):
                continue
            if market == 'onchain' and risk in ('pass', 'visible') and (
                (item.get('liquidity') or 0) < ONCHAIN_MIN_LIQUIDITY or
                (item.get('volume_24h') or 0) < ONCHAIN_MIN_VOLUME_24H
            ):
                continue
            if market == 'onchain':
                if not ONCHAIN_MIN_RISE[period] <= value <= ONCHAIN_MAX_RISE:
                    continue
            items.append(item)
        if market == 'onchain':
            # Collapse only exact addresses mapped to one provider project ID.
            # No symbol/name/website heuristic can establish cross-chain identity.
            grouped = {}
            for item in items:
                group_key = 'project:' + item['project_id'] if item.get('project_id') else 'contract:' + item['id']
                grouped.setdefault(group_key, []).append(item)
            merged = []
            for members in grouped.values():
                primary = max(members, key=lambda x: (x.get('liquidity') or 0, x.get('volume_24h') or 0, x['id']))
                primary['linked_contracts'] = [
                    {'chain': m['chain'], 'address': m['address'], 'status': m['security']['status'],
                     'period_change': m['period_change'], 'liquidity': m.get('liquidity'),
                     'pair': m.get('pair')} for m in members
                ] if len(members) > 1 else []
                merged.append(primary)
            items = merged
            # Counts must represent the current period's eligible rising assets, not the
            # historical security inventory. Calculate all statuses even under a risk tab.
            items.sort(key=lambda x: (x.get(sort_by) is None,
                                      -(x.get(sort_by) or 0) if sort_dir == 'desc' else x.get(sort_by) or 0,
                                      -x['period_change'], x['id']))
            matching_count = len(items)
            items = items[:ONCHAIN_DISPLAY_LIMIT]
        else:
            items.sort(key=lambda item: (-item['period_change'], item['id']))
            matching_count = len(items)
        for rank, item in enumerate(items, 1):
            item['rank'] = rank
        return {'market': market, 'period': period, 'asset_group': asset_group, 'items': items, 'health': health,
                'available_chains': available_chains,
                'coverage': dict(coverage),
                'project_mapping_ready': bool(identities) if market == 'onchain' else None,
                'benchmark_change': benchmark,
                'asof': now, 'counts': dict(counts), 'history_counts': dict(history_counts),
                'quality_counts': dict(quality_counts),
                'quality_thresholds': {'liquidity': ONCHAIN_MIN_LIQUIDITY, 'volume_24h': ONCHAIN_MIN_VOLUME_24H},
                'inventory_counts': dict(inventory_counts), 'global_inventory_counts': dict(global_inventory_counts),
                'matching_count': matching_count, 'display_limit': ONCHAIN_DISPLAY_LIMIT if market == 'onchain' else None,
                'rise_threshold_pct': ONCHAIN_MIN_RISE.get(period) if market == 'onchain' else None,
                'max_rise_pct': ONCHAIN_MAX_RISE if market == 'onchain' else None,
                'risk': risk, 'chain': chain,
                'universe_count': len(rows),
                'ranked_count': len(items), 'warning': '链上仅覆盖已发现标的；通过筛查不等于官方认证或保证可卖出。'
                if market == 'onchain' else '加密与股票/ETF各自按24h成交额选前150，商品/汇率另列。bStock现货与股票永续是不同产品；现货标记依据币安完整交易目录，不受本榜前150限制。历史基准为小时级；BTC/ETH相对强度仅用于加密筛选。'}
    finally:
        db.close()
