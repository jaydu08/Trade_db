from datetime import date, datetime
from unittest import TestCase
from modules.monitor.slow_trend import (endpoint, extend, sessions, evidence, rank, features, BJT, equity, canonical)


def sample():
    return dict(market='HK',session_date='2026-12-24',counts={'pool':60,'quotes':60,'sampled':60},
        rows=[dict(symbol=str(1000+i),name='x',sector='a',amount=100,cap=4000,
                   prices=[10*(1+(i+10)/8000)**j for j in range(60)],volume=[1000+i]*60) for i in range(60)])


class TestSlow(TestCase):
    def test_holiday(self):
        self.assertEqual(str(endpoint('HK',datetime(2026,12,25,17,tzinfo=BJT))),'2026-12-24')
        self.assertEqual(str(endpoint('HK',datetime(2026,12,31,12,9,tzinfo=BJT))),'2026-12-30')
        self.assertEqual(str(endpoint('HK',datetime(2027,1,1,18,tzinfo=BJT))),'2026-12-31')
        self.assertEqual(str(endpoint('CN',datetime(2027,1,1,18,tzinfo=BJT))),'2026-12-31')
        self.assertEqual(str(endpoint('US',datetime(2026,12,27,17,tzinfo=BJT))),'2026-12-24')
        self.assertEqual(features(sample())[0]['baseline_dates'],['2026-12-04','2026-10-23'])

    def test_ranks(self):
        data=sample()
        a=rank(data,lambda *_:{})['items']
        self.assertEqual(len(a),10)
        self.assertEqual(a[0]['symbol'],'1059')
        self.assertFalse(a[0]['inst_used'])
        data['rows'].reverse()
        for r in data['rows']:
            r['volume']=[v*100 for v in r['volume']]
        self.assertEqual([r['symbol'] for r in a],[r['symbol'] for r in rank(data,lambda *_:{})['items']])

    def test_coverage(self):
        data=sample()
        data['rows']=[]
        with self.assertRaises(ValueError):
            rank(data,lambda *_:{})

    def test_evidence(self):
        d=date(2026,12,24)
        x=dict(key='institution_holding',source='fixture',asof='20263',start_value=1,end_value=2,delta_abs=1)
        self.assertEqual(evidence([x],d)['delta'],1)
        for item in (dict(x,asof='20264'),dict(x,asof='20261'),dict(x,key='insider'),dict(x,key='sec13f_local')):
            self.assertIsNone(evidence([item],d))

    def test_identity(self):
        self.assertEqual(canonical('105.AAPL','US'),'AAPL')
        self.assertFalse(equity('07552','inverse','HK'))
        self.assertFalse(equity('SOXL','x','US'))

    def test_continuity(self):
        old=sample()['rows'][0]
        q=dict(timestamp='2026-12-24 11:59:59',price=12,volume=100,prev_close=old['prices'][-1])
        end=date(2026,12,24)
        self.assertIsNone(extend(old,q,'HK',end))
        q['timestamp']='2026-12-24 12:10:01'
        self.assertEqual(extend(old,q,'HK',end)[0][-1],12)
        q['prev_close']=1
        self.assertIsNone(extend(old,q,'HK',end))
        self.assertIsNone(extend(old,q,'HK',date(2026,12,25)))
