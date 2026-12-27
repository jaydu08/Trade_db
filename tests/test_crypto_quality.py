import json
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from modules.monitor import crypto_trend as trend


class MarketQualityTests(unittest.TestCase):
    def test_oidated_quantities_and_missing_window(self):
        end = 180000
        for age, baseline_offset, status, change in (
            (100, 0, 'ok', 25), (100, -7200, 'incomplete', None),
            (10000, 0, 'stale', None), (-1, 0, 'stale', None),
        ):
            item = {'market': 'futures', 'oi_notional': 100000,
                    'oi_history': [{'ts': end, 'quantity': 125},
                                   {'ts': end - 43200 + baseline_offset, 'quantity': 100}]}
            trend.attach_oi(item, end + age, 43200)
            self.assertEqual(item['oi_change_percent'], change)
            self.assertEqual(item['oi_status'], status)
            self.assertNotIn('oi_history', item)
            if status == 'stale':
                self.assertIsNone(item['oi_notional'])

    def test_filter_rows_before_rank(self):
        now = 180000
        with tempfile.TemporaryDirectory() as td:
            file = Path(td) / 'quotes.db'
            db = sqlite3.connect(file)
            db.execute('CREATE TABLE assets(id TEXT PRIMARY KEY,market TEXT,payload TEXT)')
            db.execute('CREATE TABLE health(component TEXT,payload TEXT,updated REAL)')
            db.execute('CREATE TABLE bars(id TEXT,ts INTEGER,price REAL,source TEXT,PRIMARY KEY(id,ts,source))')
            db.execute('INSERT INTO health VALUES(?,?,?)',
                       ('spot', json.dumps({'selected_symbols':['A','B','C','D','E']}), now))
            for symbol, age, price in [('A',0,110), ('B',1000,115), ('C',0,95),
                                       ('D',-1,120), ('E',0,105), ('Outside',0,115)]:
                item=dict(id='spot:'+symbol,market='spot',symbol=symbol,updated=now-age,price=price)
                db.execute('INSERT INTO assets VALUES(?,?,?)', (item['id'],'spot',json.dumps(item)))
                if symbol!='E':
                    db.execute('INSERT INTO bars VALUES(?,?,?,?)', (item['id'],now-age-43200,100,'binance'))
            db.commit()
            db.close()
            with patch.object(trend,'DB_PATH',str(file)), patch.object(trend,'ALPHA_ROOT',td), patch.object(trend.time,'time',return_value=now):
                result=trend.get_crypto_trend('spot', '12h')
            self.assertEqual([r['symbol'] for r in result['items']], ['A'])
            self.assertEqual(result['coverage'],dict(calculated=2, stale=2, incomplete=1, non_rising=1))
            self.assertEqual(result['ranked_count'], 1)
            self.assertEqual(result['universe_count'], 5)
            self.assertIsNone(result['benchmark_change'])

    def test_fixed_hour_retains_actual_time(self):
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.row_factory=sqlite3.Row
        db.execute('CREATE TABLE bars(id TEXT,ts INTEGER,price REAL,source TEXT,PRIMARY KEY(id,ts,source))')
        db.executemany('INSERT INTO bars VALUES(?,?,?,?)',
                       [('abc',176380,20,'dex:pool'), ('abc',176400,999,'dex:other'),
                        ('abc',89965,10,'dex:pool')])
        self.assertEqual(trend.onchain_hourly_return(db,dict(id='abc',pair='pool'),86400,180000),
                         (100,89965,'fixed_hour_history',176380))
        db.execute("UPDATE bars SET ts=86000 WHERE ts=89965")
        self.assertIsNone(trend.onchain_hourly_return(db,dict(id='abc',pair='pool'),86400,180000)[0])

    def test_external_links_and_expiration(self):
        self.assertIsNone(trend.safe_link('javascript:bad'))
        self.assertIsNone(trend.safe_link('data:text/plain,abc'))
        self.assertIsNone(trend.safe_link('https://a:b@test.com/'))
        self.assertEqual(trend.safe_link('https://example.org'), 'https://example.org')
        sec=trend.effective_security(dict(status='pass',pair='p',expires_at=120), 'p',120)
        self.assertEqual(sec['status'],'unknown')

    def test_identity_restart_and_expiry(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'ids.json'
            rows = {'solana:AbC': 'project', 'base:0xa': ''}
            trend._save_directory(path, 100, rows)
            self.assertEqual(trend._restore_directory(path, 101)['addresses'], rows)
            self.assertFalse(trend._restore_directory(path, 99))
            self.assertFalse(trend._restore_directory(path, 86500))
            path.write_text('{')
            self.assertFalse(trend._restore_directory(path, 101))

    def test_identity_cold_read_is_nonblocking_and_does_not_merge_conflicts(self):
        cache={'addresses':{},'until':0}
        with patch.object(trend,'_identity_cache',cache), patch.object(trend,'_identity_lock',threading.Lock()), \
                patch.object(trend.threading,'Thread') as spawn, patch.object(trend.requests,'get') as get:
            self.assertEqual(trend.project_identities(), {})
            self.assertEqual(trend.project_identities(), {})
            spawn.assert_called_once()
            get.assert_not_called()
            get.return_value.json.return_value=[
                {'id':'a','platforms':{'base':'0xA'}}, {'id':'b','platforms':{'base':'0xa'}},
                {'id':'c','platforms':{'solana':'AbC'}}]
            with patch.object(trend, '_save_directory'):
                trend._refresh_identities()
            self.assertFalse(cache['addresses']['base:0xa'])
            self.assertEqual(cache['addresses']['solana:AbC'], 'c')

    def test_agent_windows_are_independent_of_ui_eligibility(self):
        """The read-only page must not trim the source for daily / weekly / monthly scans."""
        import sys
        from datetime import datetime, timezone
        with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[1] / 'scripts'), *sys.path]):
            from generate_agent_snapshot import crypto_snapshot
            from generate_agent_period_snapshot import crypto_period
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / 'trend.sqlite'
            db = sqlite3.connect(path)
            db.executescript("""
                CREATE TABLE assets(id TEXT PRIMARY KEY,market TEXT,payload TEXT);
                CREATE TABLE security(id TEXT PRIMARY KEY,payload TEXT);
                CREATE TABLE health(component TEXT,payload TEXT,updated REAL);
                CREATE TABLE bars(id TEXT,ts INTEGER,price REAL,source TEXT,PRIMARY KEY(id,ts,source));
            """)
            now = datetime(2026, 12, 24, 12, tzinfo=timezone.utc)
            ts = int(now.timestamp())
            symbols = ['AUSDT', 'bStockUSDT']
            for market in ('spot', 'futures', 'onchain'):
                health = dict(selected_symbols=symbols, crypto_selected_symbols=symbols, status='ok')
                db.execute('INSERT INTO health VALUES(?,?,?)', (market, json.dumps(health), ts))
                for i, price in enumerate((120, 80)):
                    key = f'{market}:{symbols[i]}'
                    row = dict(id=key, market=market, price=price, updated=ts, symbol=symbols[i],
                               oi_history=[dict(ts=ts-43200,quantity=200),dict(ts=ts,quantity=250)],
                               oi_notional=15000, volume_24h=100000, liquidity=100000)
                    source = 'binance'
                    bars = [(ts-43200, 100), (ts-7*86400, 100), (ts-30*86400, 100)]
                    if market == 'onchain':
                        row.update(symbol='SAME', chain='solana', address=f'Ca{i}', pair=f'Pool{i}')
                        source = 'dex:' + row['pair']
                        bars.extend([(ts-3600, price), (ts-3600-86400, 100)])
                    db.execute('INSERT INTO assets VALUES(?,?,?)', (key, market, json.dumps(row)))
                    db.executemany('INSERT INTO bars VALUES(?,?,?,?)', [(key,t,v,source) for t,v in bars])
            db.commit()
            db.close()
            def exported():
                return [crypto_snapshot(path,now)[0]] + [crypto_period(path,d,now)[0] for d in (7,30)]
            before = exported()
            with patch.object(trend,'DB_PATH',str(path)), patch.object(trend,'ALPHA_ROOT',td), \
                    patch.object(trend.time,'time',return_value=ts), patch.object(trend,'project_identities',return_value={}):
                for market in ('futures','spot','onchain'):
                    result=trend.get_crypto_trend(market, '24h' if market=='onchain' else '12h', risk='visible')
                    self.assertEqual(len(result['items']),1)
                    if market=='futures':
                        self.assertEqual(result['items'][0]['oi_change_percent'],25)
            self.assertEqual(exported(),before)
            for rows in before:
                for market in ('futures','spot','onchain'):
                    matches = [v for v in rows if v['market']==market]
                    self.assertEqual([v['direction'] for v in matches], ['up','down'])
                    if market=='onchain':
                        self.assertEqual([v['contract_address'] for v in matches], ['Ca0','Ca1'])
                    else:
                        self.assertEqual([v['symbol'] for v in matches], symbols)
            self.assertEqual([v['oi_quantity_change_pct'] for v in before[0] if v['market']=='futures'], [25,25])
