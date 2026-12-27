"""Exercise the US cash join on both daily paths and the 7/30-day rankings."""
from datetime import date, datetime, timedelta
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
import generate_agent_snapshot as daily
import generate_agent_period_snapshot as period


NOW = datetime.fromisoformat('2026-12-21T19:00:00+08:00')
DAY = '2026-12-18'  # Friday before the Monday publication.
CHECK = '2026-12-19T01:00:00+00:00'
SOURCE = 'US regular turnover (USD)'


class USSnapshotTurnover(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root/'data').mkdir()
        self.path = self.root/'data/ledger.db'
        with sqlite3.connect(self.path) as db:
            db.executescript('CREATE TABLE trenddailybar(date,market,symbol,name,close,amount,turnover_rate,'
                             'source,catalyst_tags,updated_at);CREATE TABLE trendseedpool(date,market,symbol);'
                             'CREATE TABLE dailyrank(id INTEGER PRIMARY KEY,date,market,symbol,change_pct);')
        self.records = {}
        self.reader = patch('modules.ingestion.us_turnover.lookup',return_value=self.records)
        self.lookup = self.reader.start()
        self.addCleanup(self.reader.stop)

    def bar(self, day, price, symbol='105.MSTR', amount=0, source='heatmap', stamp=CHECK):
        archive = date.fromisoformat(day) + timedelta(days=int(source!='trend_pool_history_backfill'))
        with sqlite3.connect(self.path) as db:
            db.execute('INSERT INTO trenddailybar VALUES(?,?,?,?,?,?,?,?,?,?)',
                       (str(archive),'US',symbol,symbol,price,amount,0,source,'',stamp))

    def history(self, symbol='105.MSTR', amount=0, source='heatmap'):
        for d,p in [('2026-11-18',100),('2026-12-01',100),('2026-12-11',100),
                    ('2026-12-14',98),('2026-12-17',94),(DAY,90)]:
            self.bar(d,p,symbol,amount,source)
            self.records[daily.amount_symbol('US',symbol),d]=(p,200 if d>='2026-12-17' else 100,SOURCE,CHECK)

    def daily_rows(self):
        _,_,legacy,_,_ = daily.stock_snapshot(self.root,NOW)
        _,down,_,weak,_ = daily.stock_anomaly_snapshot(self.root,NOW)
        self.assertEqual(down,weak)
        self.assertEqual(len(down),1)
        self.assertEqual(len(legacy),1)
        return legacy[0],down[0]

    def test_friday_to_monday_includes_alias_and_preserves_share_classes(self):
        self.history('106.BRK.B')
        self.records['BRK',DAY]=(90,999,SOURCE,CHECK)
        for row in self.daily_rows():
            self.assertEqual(row['symbol'],'106.BRK.B')
            self.assertEqual(row['session_date'],DAY)
            self.assertEqual(row['amount'],200)
            self.assertEqual(row['amount_unit'],'USD')
            self.assertEqual(row['amount_quality'],'observed')
            self.assertEqual(row['amount_source'],SOURCE)
            self.assertEqual(row['amount_source_checked_at'],CHECK)
            self.assertEqual(row['amount_observed_at'],DAY)
            self.assertEqual(row['price'],90)
        for call in self.lookup.call_args_list:
            self.assertEqual(call.args[1:],({date.fromisoformat(DAY)},{'BRK.B'}))
            self.assertEqual(call.kwargs['cutoff'],NOW)

    def test_price_session_cutoff_and_missing_value_do_not_imply_zero(self):
        self.history()
        self.records['MSTR','2026-12-19']=(90,800,SOURCE,CHECK)
        for bad in (None, (90.01,200,SOURCE,CHECK), (90,0,SOURCE,CHECK),
                    (90,200,SOURCE,'2026-12-21T11:00:01Z'),
                    (90,200,SOURCE,'2026-12-18T20:00:00Z'),
                    (90,200,SOURCE,'2026-12-19T01:00:00')):
            with self.subTest(record=bad):
                self.records['MSTR',DAY]=bad
                for row in self.daily_rows():
                    self.assertIsNone(row['amount'])
                    self.assertIsNone(row['amount_source'])
                    self.assertTrue(row['amount_missing_reason'])
                rows,_=period.stock_period(self.root,7,NOW,{})
                self.assertIsNone(rows[0]['amount_latest'])
                self.assertIsNone(rows[0]['amount_change_pct'])
                self.assertTrue(rows[0]['amount_missing_reason'])

    def test_positive_archive_kept_and_legacy_proxy_not_promoted(self):
        self.history(amount=123)
        for row in self.daily_rows():
            self.assertEqual(row['amount'],123)
            self.assertEqual(row['amount_source'],'TrendDailyBar:heatmap')
            self.assertEqual(row['amount_quality'],'archive_unverified')
        self.assertTrue(self.lookup.called)
        rows,_=period.stock_period(self.root,7,NOW,{})
        self.assertEqual(rows[0]['amount_latest'],123)
        self.assertEqual(rows[0]['amount_source'],'heatmap')
        self.assertEqual(rows[0]['amount_status'],'archive_unverified')
        self.assertIsNone(rows[0]['amount_change_basis'])
        self.assertIn('conflicting',rows[0]['amount_change_missing_reason'])
        self.records['MSTR',DAY]=(90,123,SOURCE,CHECK)
        for row in self.daily_rows():
            self.assertEqual(row['amount'],123)
            self.assertEqual(row['amount_source'],'TrendDailyBar:heatmap')
            self.assertEqual(row['amount_quality'],'observed')
            self.assertEqual(row['amount_verified_by'],SOURCE)
        rows,_=period.stock_period(self.root,7,NOW,{})
        self.assertEqual(rows[0]['amount_status'],'observed')
        self.assertEqual(rows[0]['amount_verified_by'],SOURCE)
        self.assertEqual(rows[0]['amount_change_basis']['source'],SOURCE)
        self.assertEqual(rows[0]['amount_source'],'heatmap')
        self.records.clear()
        rows,_=period.stock_period(self.root,7,NOW,{})
        self.assertIsNone(rows[0]['amount_change_pct'])

    def test_verified_archive_is_not_overwritten(self):
        self.history(amount=123,source='agent_us_verified_close')
        for row in self.daily_rows():
            self.assertEqual(row['amount'],123)
            self.assertEqual(row['amount_quality'],'observed')
            self.assertEqual(row['amount_source'],'TrendDailyBar:agent_us_verified_close')
        rows,_=period.stock_period(self.root,30,NOW,{})
        self.assertEqual(rows[0]['amount_latest'],123)
        self.assertEqual(rows[0]['amount_change_pct'],0)
        self.assertEqual(rows[0]['amount_change_basis']['source'],'agent_us_verified_close')

    def test_period_amounts_match_a_single_provider_and_current_window(self):
        self.history()
        for days,pct in ((7,100),(30,66.67)):
            rows,_=period.stock_period(self.root,days,NOW,{})
            row=rows[0]
            self.assertEqual(row['return_pct'],-10)
            self.assertEqual(row['amount_latest'],200)
            self.assertEqual(row['amount_status'],'observed')
            self.assertEqual(row['amount_source'],SOURCE)
            self.assertEqual(row['amount_source_checked_at'],CHECK)
            self.assertEqual(row['amount_observed_at'],DAY)
            self.assertEqual(row['amount_currency'],'USD')
            self.assertEqual(row['amount_change_pct'],pct)
            self.assertEqual(row['amount_change_basis']['source'],SOURCE)
            self.assertGreaterEqual(min(row['amount_change_basis']['early_dates']),row['baseline_date'])
        self.records['MSTR','2026-12-14']=(98,100,'other',CHECK)
        rows,_=period.stock_period(self.root,7,NOW,{})
        self.assertIsNone(rows[0]['amount_change_pct'])
        self.assertTrue(rows[0]['amount_change_missing_reason'])

    def test_vendor_history_uses_actual_session_date(self):
        self.history(source='trend_pool_history_backfill')
        for row in self.daily_rows():
            self.assertEqual(row['session_date'],DAY)
            self.assertEqual(row['amount_observed_at'],DAY)
            self.assertEqual(row['amount'],200)

    def test_one_archive_key_cannot_assign_a_market_wide_amount_day(self):
        # Both rows have a 12/18 archive key but only the historical bar is a 12/18 close.
        for d,p in [('2026-12-16',100),('2026-12-17',90)]:
            self.bar(d,p)
        for d,p in [('2026-12-17',100),(DAY,90)]:
            self.bar(d,p,'GOOG',source='trend_pool_history_backfill')
        self.records['MSTR','2026-12-17']=(90,200,SOURCE,CHECK)
        self.records['MSTR',DAY]=(90,999,SOURCE,CHECK)
        self.records['GOOG',DAY]=(90,300,SOURCE,CHECK)
        _,_,legacy,_,_=daily.stock_snapshot(self.root,NOW)
        _,down,_,_,_=daily.stock_anomaly_snapshot(self.root,NOW)
        for rows in (legacy,down):
            self.assertEqual({r['symbol']:r['amount'] for r in rows},{'105.MSTR':200,'GOOG':300})

    def test_conflicting_alias_does_not_gain_turnover(self):
        self.history()
        self.bar('2026-12-17',95,'MSTR')
        self.bar(DAY,90,'MSTR')
        _,rows,_,_,_=daily.stock_anomaly_snapshot(self.root,NOW)
        self.assertEqual(len(rows),1)
        self.assertTrue(rows[0]['alias_conflict'])
        self.assertIsNone(rows[0]['amount'])
        self.lookup.assert_not_called()

    def test_price_and_quote_timing_must_match_before_supplement(self):
        self.history()
        path=self.root/'data/agent_us_closes'/f'{DAY}.json'
        path.parent.mkdir()
        for observed,checked,expected in (
                ('2026-12-17T16:00:00-05:00',CHECK,None),
                ('2026-12-18T16:00:00-05:00','2026-12-21T11:00:01Z',None),
                ('2026-12-19T00:00:00Z',CHECK,200)):
            quote=dict(symbol='105.MSTR',price=90,change_pct=-4,observed_at=observed,collected_at=checked)
            path.write_text(json.dumps(dict(session_date=DAY,items=[quote])))
            _,rows,_,_,_=daily.stock_anomaly_snapshot(self.root,NOW)
            self.assertEqual(rows[0]['price'],90)
            self.assertEqual(rows[0]['amount'],expected)
            if expected is None:
                self.assertIn('conflict',rows[0]['amount_missing_reason'])
        with sqlite3.connect(self.path) as db:
            db.execute("UPDATE trenddailybar SET updated_at='2026-12-21T11:00:01Z' WHERE date='2026-12-19'")
        self.assertTrue(all(r['amount'] is None for r in self.daily_rows()))

    def test_actual_daily_export_and_tg_selection_are_independent(self):
        self.history()
        directory=self.root/'data/tg_daily_boards'
        directory.mkdir()
        (directory/'US_2026-12-19.json').write_text(json.dumps({
            'items':[dict(symbol='MSTR',name='Example',change_pct=-2,trend_score=71,amount=1234)]}))
        report=daily.build_snapshot(self.root,self.root/'unused.sqlite',NOW)
        for key in ('market_anomalies','anomalies'):
            row=report[key]['stocks_down'][0]
            self.assertEqual((row['amount'],row['amount_observed_at'],row['price']),(200,DAY,90))
            self.assertEqual(report[key]['relative_weak'][0]['amount_source'],SOURCE)
        self.assertEqual(report['trend_selected'],[dict(market='US',symbol='MSTR',name='Example',
            change_pct=-2,trend_score=71,selection_source='TG daily selected board',session_date=DAY)])

    def test_unavailable_supplement_does_not_block_price(self):
        self.history()
        self.lookup.side_effect=OSError('temporary read failure')
        for row in self.daily_rows():
            self.assertEqual(row['price'],90)
            self.assertIsNone(row['amount'])
        rows,_=period.stock_period(self.root,30,NOW,{})
        self.assertEqual(rows[0]['return_pct'],-10)
        self.assertIsNone(rows[0]['amount_latest'])

    def test_real_local_us_store_to_daily_and_period_snapshots(self):
        from modules.ingestion import us_turnover as us
        self.reader.stop()
        self.history()
        for (symbol,day),(price,_,_,_) in self.records.items():
            observed=day+'T16:00:01-05:00'
            checked=datetime.fromisoformat(observed)+timedelta(minutes=1)
            quote=dict(provider='Tencent',currency='USD',symbol=symbol,session_scope='regular',
                       amount_basis='provider_reported',timestamp=observed,volume=1000,
                       price=price,amount=price*1000+100,day_low=price-1,high=price+1)
            self.assertEqual(us.save_live(self.root,date.fromisoformat(day),{symbol:quote},checked),1)
        self.assertFalse((self.root/'data/market_evidence/turnover.db').exists())
        for row in self.daily_rows():
            self.assertEqual((row['amount'],row['amount_source']),(90100,us.PRIMARY))
        for days in (7,30):
            rows,_=period.stock_period(self.root,days,NOW,{})
            self.assertEqual(rows[0]['amount_source'],us.PRIMARY)
            self.assertEqual(rows[0]['amount_change_basis']['source'],us.PRIMARY)
            self.assertEqual(rows[0]['amount_latest'],90100)
        with sqlite3.connect(us.path(self.root)) as db:
            db.execute('INSERT INTO cash SELECT day,symbol,?,close,amount+20,shares,low,high,NULL,checked_at,currency '
                       'FROM cash WHERE day=? AND source=?',(us.HISTORY,DAY,us.PRIMARY))
        self.assertTrue(all(r['amount']==90100 for r in self.daily_rows()))
        with sqlite3.connect(us.path(self.root)) as db:
            db.execute('UPDATE cash SET close=90.02 WHERE day=? AND source=?',(DAY,us.PRIMARY))
        # Do not shop an alternate provider for a coincidentally matching close.
        self.assertTrue(all(r['amount'] is None for r in self.daily_rows()))
        rows,_=period.stock_period(self.root,7,NOW,{})
        self.assertIsNone(rows[0]['amount_latest'])
        self.assertIsNone(rows[0]['amount_change_pct'])
        with sqlite3.connect(us.path(self.root)) as db:
            db.execute('UPDATE cash SET checked_at=? WHERE day=? AND source=?',
                       ('2026-12-21T11:00:01+00:00',DAY,us.PRIMARY))
        self.assertTrue(all(r['amount']==90120 and r['amount_source']==us.HISTORY for r in self.daily_rows()))
        rows,_=period.stock_period(self.root,7,NOW,{})
        self.assertEqual(rows[0]['amount_latest'],90120)
        self.assertIsNone(rows[0]['amount_change_pct'])
        with sqlite3.connect(us.path(self.root)) as db:
            db.execute('UPDATE cash SET checked_at=? WHERE day=?',('2026-12-21T11:00:01+00:00',DAY))
        self.assertTrue(all(r['amount'] is None for r in self.daily_rows()))
