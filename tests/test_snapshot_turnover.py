"""Verify the dated turnover join without live feeds, network or production state."""
from datetime import datetime
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT/'scripts')]
from generate_agent_period_snapshot import stock_period
from generate_agent_snapshot import stock_anomaly_snapshot
from modules.ingestion import session_amounts as evidence


DAY = '2026-12-18'
STAMP = '2026-12-18T10:00:00+00:00'
LATE = '2026-12-18T11:00:01+00:00'
NOW = datetime.fromisoformat('2026-12-18T19:00:00+08:00')
CODES = {'CN':'600000', 'HK':'00700'}


class TestSnapshotTurnover(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.scan = self.root / 'data/agent_market_scan'
        self.scan.mkdir(parents=True)
        env = patch.dict(os.environ, {'AGENT_MARKET_SCAN_DIR':str(self.scan)})
        env.start()
        self.addCleanup(env.stop)
        self.ledger = self.root / 'data/ledger.db'
        with sqlite3.connect(self.ledger) as db:
            db.executescript('CREATE TABLE trenddailybar(date,market,symbol,name,close,amount,turnover_rate,source,updated_at);'
                             'CREATE TABLE trendseedpool(date,market,symbol);')
        self.path = evidence.db_path(self.root)
        self.path.parent.mkdir()
        with sqlite3.connect(self.path) as db:
            db.executescript(evidence.SCHEMA)

    def add(self, m, day=DAY, price=90, amount=9000, source=None, stamp=STAMP, unit=None):
        with sqlite3.connect(self.path) as db:
            db.execute('INSERT INTO turnover VALUES(?,?,?,?,?,?,?,?)',
                       (m, day, CODES[m], source or evidence.PRIMARY[m], price, amount, stamp,
                        unit or evidence.UNIT[m]))

    def bar(self, m, day=DAY, price=90, amount=0, stamp=STAMP):
        with sqlite3.connect(self.ledger) as db:
            db.execute('INSERT INTO trenddailybar VALUES(?,?,?,?,?,?,?,?,?)',
                       (day,m,CODES[m],'Test',price,amount,0,'heatmap',stamp))

    def anomalies(self, **kwargs):
        markets = {}
        for m, s in CODES.items():
            row = dict(symbol=s, price=90, change_pct=-10, provider='Scan', observed_at=DAY+'T16:05:00+08:00',
                       source_checked_at=STAMP)
            row.update(kwargs)
            markets[m] = dict(session_date=DAY,source_universe_count=1,items=[row])
        (self.scan/(DAY+'.json')).write_text(json.dumps(dict(markets=markets)))
        _, down, _, relative_down, _ = stock_anomaly_snapshot(self.root, NOW)
        self.assertEqual(down, relative_down)
        return {i['market']:i for i in down}

    def test_daily_missing_bar_both_markets_preserve_quote_identity(self):
        for m in CODES:
            self.add(m)
        for m, row in self.anomalies().items():
            self.assertEqual((row['amount'],row['price'],row['change_pct']), (9000,90,-10))
            self.assertEqual(row['amount_source_checked_at'], STAMP)
            self.assertEqual(row['amount_source'], evidence.PRIMARY[m])
            self.assertEqual(row['amount_observed_at'], DAY)
            self.assertEqual(row['amount_unit'], evidence.UNIT[m])
            self.assertEqual(row['source'], 'Scan')
            self.assertIsNone(row['amount_missing_reason'])

    def test_daily_fallback_priority_and_cutoff(self):
        self.add('CN')
        self.add('HK', source=evidence.EM_SOURCE)
        self.bar('CN', amount=666)
        self.bar('HK', amount=333, stamp=LATE)
        rows = self.anomalies()
        self.assertEqual(rows['CN']['amount'],666)
        self.assertEqual(rows['HK']['amount_source'],evidence.EM_SOURCE)
        rows = self.anomalies(amount=1234,amount_source='Primary')
        self.assertEqual({r['amount'] for r in rows.values()},{1234})
        rows = self.anomalies(amount=1234,amount_source_checked_at=LATE)
        self.assertEqual(rows['HK']['amount'],9000)

    def test_no_cross_date_currency_or_nonpositive_amount(self):
        self.add('CN',day='2026-12-17')
        self.add('CN',amount=0)
        self.add('HK',unit='CNY')
        self.add('HK',amount=-10,source=evidence.EM_SOURCE)
        for row in self.anomalies().values():
            self.assertIsNone(row['amount'])
            self.assertTrue(row['amount_missing_reason'])

    def test_reject_conflicts_and_later_observations_for_all_windows(self):
        self.add('CN', price=90.01)
        self.add('HK', stamp=LATE)
        for m in CODES:
            self.bar(m,'2026-12-11',100)
            self.bar(m,'2026-11-18',100)
            self.bar(m)
        for item in self.anomalies().values():
            self.assertIsNone(item['amount'])
            self.assertIsNone(item['amount_source'])
        for days in (7,30):
            rows, _ = stock_period(self.root, days, NOW, {})
            self.assertEqual(len(rows),2)
            for item in rows:
                self.assertIsNone(item['amount_latest'])
                self.assertIsNone(item['amount_source_checked_at'])
                self.assertEqual(item['return_pct'],-10)

    def test_week_and_month_only_use_same_source_matching_dates(self):
        for m in CODES:
            for day, price, amount in [('2026-11-18',100,100),('2026-12-01',100,100),
                                       ('2026-12-11',100,100),('2026-12-14',98,100),
                                       ('2026-12-17',94,200),(DAY,90,200)]:
                self.bar(m,day,price)
                self.add(m, day, price, amount)
        for days, expected in [(7,100),(30,round(100*(500/300-1),2))]:
            rows,_ = stock_period(self.root, days, NOW, {})
            self.assertEqual(len(rows),2)
            for item in rows:
                m = item['market']
                self.assertEqual(item['amount_latest'],200)
                self.assertEqual(item['amount_status'],'observed')
                self.assertEqual(item['amount_source_checked_at'],STAMP)
                self.assertEqual(item['amount_source'],evidence.PRIMARY[m])
                self.assertEqual(item['amount_change_basis']['source'],evidence.PRIMARY[m])
                self.assertEqual(item['amount_change_pct'],expected)
                self.assertEqual(item['return_pct'],-10)
                self.assertEqual(item['source'],'Trade_db TrendDailyBar:heatmap')

    def test_window_does_not_stitch_providers_or_reach_before_start(self):
        for d in ('2026-12-10','2026-12-11','2026-12-14','2026-12-17',DAY):
            close = 90 if d == DAY else 100
            self.bar('CN', d, close, amount=234 if d==DAY else 0)
            self.add('CN',d,close,source=evidence.EM_SOURCE if d=='2026-12-14' else None)
        rows,_ = stock_period(self.root,7,NOW,{})
        self.assertEqual(rows[0]['amount_latest'],234)
        self.assertEqual(rows[0]['amount_source'],'heatmap')
        self.assertIsNone(rows[0]['amount_change_pct'])
        self.assertIsNone(rows[0]['amount_change_basis'])



class TestReportedSectors(unittest.TestCase):
    def test_only_same_session_equities_with_missing_industry(self):
        from generate_agent_snapshot import attach_industries
        from modules.ingestion import sector_overlay
        import agent_equity_context as ctx
        hk=dict(market='HK',session_date=DAY,symbol='1005',asset_type='STOCK')
        us=dict(market='US',session_date='2026-12-17',symbol='105.FOO',asset_type='UNKNOWN',industries=[])
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            (root/'data/slow_trend/research').mkdir(parents=True)
            rows=[hk,us,dict(hk,asset_type='ETF'),dict(hk,session_date='2026-12-17'),dict(hk,industry='保留')]
            book={'data':{'sector_map':{'FOO':['能源','iShares IWM','2026-12-17']}}}
            with patch.object(ctx,'frozen',return_value=(book,None)),patch.object(
                    sector_overlay,'read',return_value={'01005':['工业',sector_overlay.EM,DAY]}):
                attach_industries(root,rows,NOW)
            self.assertEqual(hk['industry'],'工业')
            self.assertEqual(us['industries'],['能源'])
            self.assertEqual(us['industry_asof'],'2026-12-17')
            self.assertNotIn('industry',rows[2])
            self.assertNotIn('industry',rows[3])
            self.assertEqual(rows[4]['industry'],'保留')


if __name__ == '__main__':
    unittest.main()
