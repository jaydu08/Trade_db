from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
import sqlite3
import unittest
import json

from modules.market_sessions import archive_trading_day, us_ticker
from modules.monitor.forward_book import compare, freeze, evaluate
from modules.monitor.market_board import close_board, daily_sessions, pulse, period_base
from modules.monitor.slow_trend import BJT, equity, canonical, read_board

END = date(2026, 12, 24)
NOW = datetime(2026, 12, 27, 18, tzinfo=BJT)


class TestMarketBoard(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.folder = self.root/'data/slow_trend'
        self.folder.mkdir(parents=True)
        self.db = sqlite3.connect(self.root/'data/ledger.db')
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE trenddailybar (id INTEGER PRIMARY KEY, date,market,symbol,name,close,amount,source,catalyst_tags);
            CREATE TABLE trendseedpool(date,market,symbol);
        """)

    def insert(self, d, symbol, price, src='heatmap', amt=10):
        self.db.execute('insert into trenddailybar values (NULL,?,?,?,?,?,?,?,?)',
                        (d,'US',symbol,symbol,price,amt,src,''))
        self.db.commit()

    def test_calendar(self):
        self.assertIsNone(archive_trading_day('HK',date(2026,12,25)))
        self.assertIsNone(archive_trading_day('US',date(2026,12,26)))
        self.assertEqual(archive_trading_day('US',date(2026,12,25)),END)
        self.assertEqual(str(period_base('HK',END,180)),'2026-06-26')
        self.insert('2026-12-25','INTC',100)
        self.insert('2026-12-26','INTC',125)
        self.assertEqual(daily_sessions(self.root,'US','2026-12',NOW)['archive_dates'],
                         {'2026-12-24':'2026-12-25'})

    def test_alias(self):
        self.assertEqual(us_ticker('105.BRK.B'),'BRK.B')
        self.assertNotEqual(us_ticker('BRK.B'),'B')
        self.assertEqual(canonical('700','HK'),'00700')
        self.assertFalse(equity('7552','x','HK'))
        self.assertFalse(equity('07226','x','HK'))

    def test_missing_dates_declines_and_conflicts(self):
        for i,c in enumerate('ABCDEFGHIJKL'):
            self.insert('2026-12-18',c,100)
            self.insert('2026-12-25','105.'+c,97+i,amt=None)
        self.insert('2026-12-25','L',123)
        self.insert('2026-12-25','K',107)
        self.insert('2026-12-25','XX',5)
        self.insert('2026-12-19','XX',1)
        self.insert('2026-12-25','TQQQ',122)
        self.insert('2026-12-18','TQQQ',110)
        b=close_board(self.root,'US',END,7,100)
        self.assertEqual(b['meta']['US']['counts']['valid'],11)
        self.assertEqual(''.join(r['symbol'] for r in b['markets']['US']),'KJIHGFE')
        self.assertIsNone(b['markets']['US'][1]['liquidity_percentile'])
        self.assertTrue(close_board(self.root,'US',END,30,10)['stale'])

    def test_pending_version(self):
        (self.folder/'HK.json').write_text(json.dumps(dict(market='HK',session_date=str(END),version='slow-2',items=[1])))
        self.assertTrue(read_board(self.root,'HK',NOW)['stale'])
        self.assertTrue(pulse(self.root,'HK',NOW)['pending'])

    def test_forward_missing_exit(self):
        snapshot=dict(candidates=[{'symbol':k, 'profile':'steady'} for k in 'ABCDEFGHIJK'])
        prices={c:100 for c in 'ABCDEFGHIJ'}
        self.assertIsNone(compare(snapshot,prices,prices)['same_pool'])
        prices.pop('J')
        self.assertFalse(compare(snapshot,prices,prices)['valid'])

    def test_first_publication_and_late_signal(self):
        def put(d,p,t):
            data=dict(session_date='2026-12-'+d,market='HK',rows=[dict(symbol='00001',prices=[p])])
            freeze(self.folder,data,dict(generated_at='2026-12-'+t+'T17:05:00+08:00'),
                   [dict(symbol='00001',profile='steady')])
        put('21',90,'21')
        put('22',100,'23')
        put('22',140,'22')
        put('23',110,'23')
        put('24',130,'24')
        s=evaluate(self.folder,'HK',1)
        self.assertEqual((s['stored'],s['complete'],s['late']),(4,1,1))
        self.assertEqual(s['mean_return_pct']['steady'],10)
        self.assertIsNone(evaluate(self.folder,'HK',5)['mean_return_pct']['steady'])

    def test_batch_quotes_aliases_and_exchange_time(self):
        from modules.monitor.trend_service import TrendService
        requests=[]
        def get(keys,market):
            requests.append(keys)
            q=dict(price=10,session_scope='regular',timestamp='2026-12-24 13:00:01',
                   timestamp_timezone='America/New_York',symbol='INTC')
            if len(requests)>1:
                return {'AAPL':dict(q,symbol='AAPL')}
            return {'INTC':q,'SNDK':dict(q,symbol='SNDK',timestamp='2026-12-24 12:50:00')}
        rows=TrendService._us_eod_quotes(['105.INTC','INTC','AAPL','SNDK'],NOW,date(2026,12,25),get)
        self.assertEqual(requests,[['AAPL','INTC','SNDK'],['AAPL']])
        self.assertEqual(set(rows),{'105.INTC','INTC','AAPL'})
        self.assertFalse(TrendService._us_eod_quotes(['AAPL'],NOW,date(2026,12,26),get))

    def test_forward_metrics_are_versioned_and_read_only_in_ui(self):
        from modules.monitor.slow_trend import VERSION
        from modules.monitor.forward_book import refresh_metrics
        data=dict(session_date=str(END),market='HK',rows=[dict(symbol='00001',prices=[10])])
        board=dict(version=VERSION,session_date=str(END),market='HK',items=[],
                   counts=dict(ranking_pool=30),generated_at=NOW.isoformat())
        (self.folder/'HK.json').write_text(json.dumps(board))
        freeze(self.folder,data,board,[dict(symbol='00001',profile='steady')])
        first=refresh_metrics(self.folder,'HK',END)
        self.assertEqual(first,refresh_metrics(self.folder,'HK',END))
        report=read_board(self.root,'HK',NOW)['meta']['HK']['evaluation']
        self.assertEqual([r['horizon'] for r in report],[5,20])
        self.assertTrue(all(r['stored']==1 and not r['complete'] for r in report))


class TestLongIsolation(unittest.TestCase):
    def test_legacy_long_file_cannot_fill_current_or_short_window(self):
        from modules.monitor.market_board import load_panel
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            folder=root/'data/slow_trend'
            folder.mkdir(parents=True)
            lo=period_base('US',END,180)
            base=period_base('US',END,7)
            prices={str(lo):90,str(base):99,'2026-12-21':103,'2026-12-22':106,
                    '2026-12-23':110,str(END):120}
            scenarios=('MISSING','CONFLICT','GOOD')
            (folder/'US.long.json').write_text(json.dumps(dict(session_date=str(END),
                rows={s:prices for s in scenarios})))
            db=sqlite3.connect(root/'data/ledger.db')
            self.addCleanup(db.close)
            db.executescript("""
                CREATE TABLE trenddailybar(id INTEGER PRIMARY KEY,date,market,symbol,name,close,amount,source,catalyst_tags);
                CREATE TABLE trendseedpool(date,market,symbol);
            """)
            for s in scenarios:
                for d in ('2026-12-21','2026-12-22','2026-12-23',str(END)):
                    if s=='MISSING' and d==str(END):
                        continue
                    close=200 if s=='CONFLICT' and d=='2026-12-22' else prices[d]
                    db.execute('INSERT INTO trenddailybar VALUES (NULL,?,?,?,?,?,?,?,?)',
                        (d,'US',s,s,close,10,'trend_pool_history_backfill',''))
            db.commit()
            panel=load_panel(root,'US',END)[0]
            self.assertNotIn(END,panel['MISSING'])
            self.assertNotIn(lo,panel['CONFLICT'])
            self.assertIn(lo,panel['GOOD'])
            for s in scenarios:
                self.assertNotIn(base,panel[s])
