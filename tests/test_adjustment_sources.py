"""Offline tests. Never request market data or write to a real market database."""
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from modules.monitor import adjustment_sources as a
from scripts.refresh_adjustment_sources import candidates

CHECKED=datetime(2026,12,26,8,tzinfo=timezone.utc)
CASES={
    'CN':('601100','sh601100qfq',date(2026,12,25)),
    'HK':('00700','hk00700qfq',date(2026,12,24)),
    'US':('BRK.B','BRK$B_qfq',date(2026,12,24))
}


def raw(m,events=None):
    s,var,end=CASES[m]
    if events is None:
        events=[{'d':str(end),'f':'1'},{'d':'1900-01-01','f':'2' if m=='CN' else '.5'}]
        if m=='US':
            events[0]['c']='0'
            events[1]['c']='-1'
    return 'var '+var+'= '+json.dumps({'total':len(events),'data':events})+'; /* signature */'


class FactorTests(unittest.TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        p=patch.object(a,'_now',return_value=CHECKED)
        p.start()
        self.addCleanup(p.stop)

    def test_ex_date_and_vendor_math(self):
        for m,(s,var,end) in CASES.items():
            record=a.parse(m,s,end,raw(m),CHECKED)
            self.assertEqual(a.adjust(record,end,100),100)
            self.assertEqual(a.adjust(record,end-timedelta(days=1),100),49 if m=='US' else 50)
            self.assertIsNone(a.adjust(record,end+timedelta(days=1),100))
            for price in (0,-1,float('nan'),float('inf'),True):
                self.assertIsNone(a.adjust(record,end,price))
            self.assertIsNone(a.adjust(None,end,100))
            self.assertIsNone(a.adjust(record,date(1899,1,1),100))

    def test_reject_bad_anchor_foreign_symbol_future_or_unknown_schema(self):
        for m,(s,var,end) in CASES.items():
            for bad in (raw(m).replace(var,'OTHER'),raw(m).replace(str(end),'2026-12-28'),
                        raw(m).replace('1900-01-01',str(end)),
                        raw(m).replace('"total": 2','"total": 3'),raw(m,[]),
                        raw(m).replace('"f": "1"','"f": "1.1"'),
                        raw(m).replace('"f": "1"','"f": "NaN"'),
                        raw(m)+';extra()'):
                with self.assertRaises(ValueError):
                    a.parse(m,s,end,bad,CHECKED)
        with self.assertRaises(ValueError):
            a.parse('US','BRK.B',CASES['US'][2],raw('US').replace('"-1"','"NaN"'),CHECKED)

    def test_session_after_regular_open_and_before_close(self):
        self.assertEqual(a.session_at('CN',datetime.fromisoformat('2026-12-28T09:29:59+08:00')),date(2026,12,25))
        self.assertEqual(a.session_at('HK',datetime.fromisoformat('2026-12-24T10:30:00+08:00')),date(2026,12,24))
        self.assertEqual(a.session_at('US',datetime.fromisoformat('2026-12-29T00:15:00+08:00')),date(2026,12,28))
        self.assertEqual(a.session_at('US',datetime.fromisoformat('2026-12-25T22:30:00+08:00')),date(2026,12,24))
        with self.assertRaises(ValueError):
            a.session_at('US',datetime(2026,12,25))

    @patch.object(a.requests.Session,'get')
    def test_idempotent_collect_and_dated_replay(self,get):
        for m,(s,var,end) in CASES.items():
            get.return_value=Mock(status_code=200,content=raw(m).encode())
            self.assertEqual(a.refresh(self.root,m,end,[s,'OTHER!',s]),{'requested':1,'ok':1})
            get.assert_called_once()
            get.reset_mock()
            self.assertEqual(a.refresh(self.root,m,end,[s]),{'requested':0})
            self.assertEqual(a.refresh(self.root,m,end-timedelta(days=1),[s]),{'wrong_session':1})
            self.assertEqual(a.load(self.root,m,end,CHECKED-timedelta(seconds=1)),{})
            self.assertEqual(a.load(self.root,m,end,CHECKED)[s]['checked_at'],CHECKED.isoformat())
            with self.assertRaises(ValueError):
                a.load(self.root,m,end,CHECKED.replace(tzinfo=None))
            get.assert_not_called()

    def test_corruption_or_mismatched_cache_is_unusable(self):
        s,_,end=CASES['CN']
        record=a.parse('CN',s,end,raw('CN'),CHECKED)
        for change in (dict(symbol='600000'),dict(market='US'),dict(source='unknown'),
                       dict(factors=[['2026-12-30',1.,0.]]),dict(session_date='2026-12-24')):
            a._save(self.root,'CN',end,{s:dict(record,**change)})
            self.assertEqual(a.load(self.root,'CN',end),{})
        a.path(self.root,'CN',end).write_text('unreadable')
        self.assertEqual(a.load(self.root,'CN',end),{})

    @patch.object(a.requests.Session,'get')
    def test_global_limit_cooldown(self,get):
        get.return_value=Mock(status_code=429)
        s,_,end=CASES['CN']
        self.assertEqual(a.refresh(self.root,'CN',end,[s,'600000'])['rate_stop'],1)
        self.assertEqual(a.refresh(self.root,'US',CASES['US'][2],['AAPL'])['requested'],0)
        get.assert_called_once()

    @patch('scripts.refresh_adjustment_sources.forward_book.frozen_session')
    def test_priority_and_us_local_date(self,book):
        path=self.root/'data'
        path.mkdir()
        book.return_value=dict(data=dict(rows=[dict(symbol='AAPL'),dict(symbol='QQQ')],follow_results={'MSFT':{}}))
        db=sqlite3.connect(str(path/'ledger.db'))
        try:
            db.executescript("""
            CREATE TABLE trenddailybar(symbol,name,source,date,amount,market,close);
            INSERT INTO trenddailybar VALUES('105.TSLA','Tesla','heatmap','2026-12-25',200,'US',400);
            INSERT INTO trenddailybar VALUES('TSLA','Tesla','heatmap','2026-12-24',190,'US',380);
            INSERT INTO trenddailybar VALUES('NVDA','Nvidia','trend_pool_history_backfill','2026-12-25',190,'US',380);
            """)
        finally:
            db.close()
        self.assertEqual(candidates(self.root,'US',CASES['US'][2]),['AAPL','MSFT','TSLA'])

    def test_us_split_must_not_double_adjust_ambiguous_yahoo_closes(self):
        s,_,end=CASES['US']
        record=a.parse('US',s,end,raw('US'),CHECKED)
        d=end-timedelta(days=1)
        self.assertEqual(a.adjust(record,d,100,'Tencent EOD'),49)
        self.assertIsNone(a.adjust(record,d,50,'Yahoo US daily'))
        self.assertEqual(a.adjust(record,end,50,'Yahoo close'),50)

    def test_reject_non_session_event_but_allow_old_sentinel(self):
        s,_,end=CASES['US']
        with self.assertRaisesRegex(ValueError,'non_session_event'):
            a.parse('US',s,end,raw('US').replace(str(end),'2026-12-20'),CHECKED)
        a.parse('US',s,end,raw('US'),CHECKED)

    @patch.object(a,'_bao_collect')
    @patch.object(a.requests.Session,'get')
    def test_baostock_event_alignment_reference_and_identity(self,get,backup):
        end=CASES['CN'][2]
        rows=[dict(code='sh.689009',dividOperateDate='2025-10-31',foreAdjustFactor='0.971361'),
              dict(code='sh.689009',dividOperateDate='2026-08-07',foreAdjustFactor='1.0')]
        r=a._bao_parse('689009',end,rows,CHECKED)
        get.return_value=Mock(status_code=200,content=raw('CN',[]).replace('601100','689009').encode())
        backup.return_value={'689009':r}
        self.assertEqual(a.refresh(self.root,'CN',end,['689009'])['bao'],1)
        stored=a.load(self.root,'CN',end)['689009']
        self.assertEqual(stored['source'],a.BAO)
        self.assertAlmostEqual(a.adjust(stored,date(2026,6,29),37.84),36.75630024)
        self.assertEqual(a.adjust(stored,date(2026,8,7),42.35),42.35)
        with self.assertRaisesRegex(ValueError,'identity'):
            a._bao_parse('600256',end,rows,CHECKED)

    def test_yahoo_verification_requires_unchanged_closes_for_every_day(self):
        end=CASES['US'][2]
        ds=[end-timedelta(days=i) for i in range(42,-1,-1)
            if a.us_is_session(end-timedelta(days=i))]
        ts=[datetime(d.year,d.month,d.day,10,tzinfo=a.NY).timestamp() for d in ds]
        chart=dict(timestamp=ts,meta=dict(symbol='TE',currency='USD',
                   instrumentType='EQUITY',exchangeTimezoneName=a.NY.key),
                   indicators=dict(quote=[dict(close=[10.]*len(ts))],
                                   adjclose=[dict(adjclose=[10.]*len(ts))]))
        r=a._yahoo_unchanged('TE',end,chart,CHECKED)
        self.assertEqual(a.adjust(r,end,10.),10.)
        self.assertIsNone(a.adjust(r,end,10.5))
        self.assertIsNone(a.adjust(r,ds[0]-timedelta(days=2),10.))
        with self.assertRaises(ValueError):
            a._yahoo_unchanged('TE',end,dict(chart,events={'splits':{'a':1}}),CHECKED)
        with self.assertRaises(ValueError):
            a._yahoo_unchanged('MSTR',end,chart,CHECKED)
        chart['indicators']['adjclose'][0]['adjclose'][3]=9.6
        with self.assertRaises(ValueError):
            a._yahoo_unchanged('TE',end,chart,CHECKED)
        chart['events']={'dividends':{'d':{'date':ts[6],'amount':.4}}}
        r=a._yahoo_unchanged('TE',end,chart,CHECKED)
        self.assertIsNone(a.adjust(r,ds[5],10.))
        self.assertEqual(a.adjust(r,ds[6],10.),10.)
