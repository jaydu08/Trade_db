"""Offline tests for calendar-aligned, forward-adjusted daily/weekly/monthly exports."""
import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import generate_agent_snapshot as daily
import generate_agent_period_snapshot as period
from modules.monitor import adjustment_sources as source


END = date(2026, 12, 24)
NOW = datetime.fromisoformat('2026-12-25T10:00:00+08:00')
SYMBOLS = {'CN': '600001', 'HK': '00700', 'US': '105.TEST'}


class SnapshotQFQ(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.data = self.root / 'data'
        self.data.mkdir()
        self.db = self.data / 'ledger.db'
        with sqlite3.connect(self.db) as db:
            db.executescript('''
                CREATE TABLE trenddailybar (date,market,symbol,name,close,amount,turnover_rate,
                                            source,catalyst_tags,updated_at);
                CREATE TABLE trendseedpool(date,market,symbol);
                CREATE TABLE dailyrank(id INTEGER PRIMARY KEY,date,market,symbol,change_pct);
            ''')
        clock = patch.object(source, '_now', return_value=NOW + timedelta(days=1))
        clock.start()
        self.addCleanup(clock.stop)

    def factor(self, m, checked=None, start='2026-01-06'):
        code = daily.amount_symbol(m, SYMBOLS[m])
        row = dict(market=m, symbol=code, session_date=str(END), source=source.SOURCES[m],
                   checked_at=checked or ('2026-12-25T03:00:00+08:00' if m == 'US' else
                                          '2026-12-24T17:30:00+08:00'),
                   factors=[[start, 2 if m == 'CN' else .5, 1 if m == 'US' else 0],
                            [str(END), 1, 0]])
        source._save(self.root, m, END, {code: row})

    def add(self, m, day, close, symbol=None, archive_source='heatmap'):
        archive = date.fromisoformat(day)
        if m == 'US' and archive_source != 'trend_pool_history_backfill':
            archive += timedelta(days=1)
        ts = '2026-12-25T04:00:00+08:00' if m == 'US' else '2026-12-24T17:45:00+08:00'
        with sqlite3.connect(self.db) as db:
            db.execute('INSERT INTO trenddailybar VALUES(?,?,?,?,?,?,?,?,?,?)',
                       (str(archive), m, symbol or SYMBOLS[m], 'Example', close,
                        12345, 1, archive_source, '', ts))

    def test_split_before_ranking_in_all_markets(self):
        for m in SYMBOLS:
            self.factor(m)
            for d in ('2026-11-24', '2026-12-09', '2026-12-17', '2026-12-21'):
                self.add(m, d, 100)
            self.add(m, str(END), 56.1 if m == 'US' else 55)
        for days in (7, 30):
            rows, _ = period.stock_period(self.root, days, NOW, {('CN', '600001'): 99})
            self.assertEqual({r['market'] for r in rows}, set(SYMBOLS))
            for row in rows:
                self.assertEqual(row['return_pct'], 10)
                self.assertEqual(row['phase_returns_pct'], dict(earlier_half=0, recent_half=10))
                self.assertEqual((row['direction'], row['price_adjustment'], row['trend_score']),
                                 ('up', 'qfq', 50))
                self.assertEqual(row['price'], 56.1 if row['market'] == 'US' else 55)
                self.assertEqual(row['amount_latest'], 12345)
                self.assertEqual(row['session_date'], str(END))

    def test_exact_baseline_and_partial_factor_coverage(self):
        self.add('CN', '2026-12-17', 100)
        self.add('CN', str(END), 55)
        for checked, start, reason in [
            ('2026-12-24T21:00:00+08:00', '2026-01-06', 'qfq_factor_unavailable'),
            (None, '2026-12-18', 'qfq_window_unverified'),
        ]:
            self.factor('CN', checked=checked, start=start)
            rows, health = period.stock_period(self.root, 7, NOW.replace(day=24, hour=19), {})
            self.assertFalse(rows)
            self.assertEqual(health[0]['qfq_exclusions'], {reason: 1})
            self.assertIsNone(health[0]['excluded_candidates'][0]['return_pct'])
        self.factor('CN')
        self.add('CN', '2026-12-16', 40, '600002')
        self.add('CN', str(END), 41, '600002')
        rows, health = period.stock_period(self.root, 7, NOW, {})
        self.assertEqual(len(rows), 1)
        self.assertEqual(health[0]['qfq_exclusions'], {'missing_exact_session_baseline': 1})
        self.assertEqual(rows[0]['phase_returns_pct'], dict(earlier_half=None, recent_half=None))

    def test_malformed_series_is_excluded_after_adjustment(self):
        self.factor('HK')
        for d, p in [('2026-12-17', 100), ('2026-12-22', 500), (str(END), 55)]:
            self.add('HK', d, p)
        rows, health = period.stock_period(self.root, 7, NOW, {})
        self.assertFalse(rows)
        self.assertEqual(health[1]['qfq_exclusions'], {'qfq_price_jump': 1})

    def test_daily_us_reference_is_distinct_from_computed_qfq(self):
        self.factor('US')
        self.add('US', '2026-12-23', 100, archive_source='trend_pool_history_backfill')
        self.add('US', str(END), 56.1)
        self.add('US', '2026-12-23', 100, 'NODATA')
        self.add('US', str(END), 25, 'NODATA')
        up, down, _, _, coverage = daily.stock_anomaly_snapshot(self.root, NOW)
        self.assertFalse(down)
        self.assertEqual((up[0]['change_pct'], up[0]['price_adjustment']), (10, 'qfq'))
        self.assertEqual(coverage[-1]['excluded_reason_counts']['qfq_factor_unavailable'], 1)
        path = self.data / 'agent_us_closes' / f'{END}.json'
        path.parent.mkdir()
        path.write_text(json.dumps(dict(session_date=str(END), items=[
            dict(symbol='NODATA', price=25, change_pct=-2, observed_at='2026-12-24T13:00:00-05:00',
                 collected_at='2026-12-25T04:30:00+08:00')])))
        up, down, *_ = daily.stock_anomaly_snapshot(self.root, NOW)
        self.assertEqual((down[0]['change_pct'], down[0]['price_adjustment']),
                         (-2, 'provider_session_return'))

    def test_legacy_daily_multi_period_uses_trading_session_anchors(self):
        self.factor('CN')
        for d in ('2026-12-15', '2026-12-21', '2026-12-23'):
            self.add('CN', d, 100)
        self.add('CN', str(END), 55)
        _, up, *_ = daily.stock_snapshot(self.root, NOW.replace(day=24, hour=19))
        self.assertEqual(up[0]['returns_pct'], {'1d': 10, '3d': 10, '7d': 10})
        self.assertEqual(up[0]['price_adjustment'], 'qfq')

    def test_day_scan_and_tg_quote_do_not_claim_adjusted_history(self):
        self.factor('CN')
        self.add('CN', str(END), 55)
        now = NOW.replace(day=24, hour=19)
        row = dict(symbol='600001', name='Example', price=55, change_pct=4)
        scan = self.data / 'agent_market_scan' / f'{END}.json'
        scan.parent.mkdir()
        scan.write_text(json.dumps(dict(markets={'CN': dict(session_date=str(END),
                                       source_universe_count=1, items=[row])})))
        board = self.data / 'tg_daily_boards' / f'CN_{END}.json'
        board.parent.mkdir()
        board.write_text(json.dumps(dict(items=[row])))
        report = daily.build_snapshot(self.root, self.root / 'unused.sqlite', now)
        for item in (report['trend_selected'][0], report['anomalies']['stocks_up'][0]):
            self.assertEqual(item['price_adjustment'], 'provider_session_return')
            self.assertEqual(item['change_pct'], 4)

    def test_no_raw_fallback_even_after_lost_factor_directory(self):
        book = self.data / 'slow_trend/research/HK/2026-12-24.slow-8.json.gz'
        book.parent.mkdir(parents=True)
        book.touch()
        self.add('HK', '2026-12-17', 100)
        self.add('HK', str(END), 55)
        rows, health = period.stock_period(self.root, 7, NOW, {})
        self.assertFalse(rows)
        self.assertEqual(health[1]['qfq_exclusions'], {'qfq_factor_unavailable': 1})
