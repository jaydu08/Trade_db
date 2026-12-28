import unittest
from datetime import date
from scripts.rotation_universe import instrument
from scripts.build_rotation_market import series
from modules.monitor.sector_rotation import sector_rotation


def item(venue, ticker, kind='stock', spec='common', currency='USD'):
    return {'s':venue+':'+ticker,'d':[ticker,'Test',kind,[spec],'Finance','Major Banks',
        currency,1798122600,100,500,True]}


class BroadRotation(unittest.TestCase):
    def test_listing(self):
        self.assertIsNone(instrument('US',item('NASDAQ','ETF','fund','etf')))
        self.assertIsNone(instrument('US',item('NASDAQ','ABC',spec='preferred')))
        self.assertIsNone(instrument('US',item('OTC','ABC')))
        self.assertEqual(instrument('US',item('NYSE','BABA','dr',''))[0],'BABA')
        self.assertEqual(instrument('HK',item('HKEX','700',currency='HKD'))[0],'00700')
        self.assertIsNone(instrument('HK',item('HKEX','80700',currency='CNY')))
        self.assertIsNone(instrument('CN',item('SSE','508060',currency='CNY')))
        self.assertEqual(instrument('CN',item('SZSE','000001',currency='CNY'))[0],'000001')

    def test_extra_listings(self):
        from modules.ingestion.rotation_listings import hk_equities, us_equities
        equity=('00001','Test','Equity','Main board',100,'A')
        self.assertFalse(list(hk_equities([('02986','FOO RTS','Equity','Main board',100,'B')])))
        other=('80001','Test RMB','Equity','Main board',100,'A')
        self.assertEqual(list(dict(hk_equities([equity,other]))),['00001'])
        row={'Listing Exchange':'Q','Symbol':'FOO','Test Issue':'N','ETF':'N',
             'Security Name':'Foo Common Stock'}
        self.assertIn('FOO',dict(us_equities([row])))
        row['Security Name']='Foo Common Stock When Issued'
        self.assertFalse(list(us_equities([row])))
        row['Security Name']='Warrants for Foo Common Stock'
        self.assertFalse(list(us_equities([row])))
        self.assertIsNone(instrument('US',item('NASDAQ','FOO',kind='fund',spec='closedend')))

    def test_legacy_issue_label(self):
        from modules.ingestion.rotation_listings import remove_pending
        rows={'SNDK':{'day':'2026-12-24'},'AXMVV':{'day':None}}
        remove_pending(rows,set(rows))
        self.assertEqual(list(rows),['SNDK'])

    def test_same_close(self):
        end=date(2026,12,24)
        info=dict(venue='NASDAQ',day=str(end),close=100)
        raw=dict(symbol='TEST',venue='NASDAQ',end=str(end),prices={str(end):100})
        self.assertIn(end,series(raw,'TEST',info,end))
        for change in [dict(symbol='OTHER'),dict(venue='NYSE'),dict(end='2026-12-23'),
                       dict(prices={str(end):102})]:
            self.assertFalse(series(dict(raw,**change),'TEST',info,end))

    def test_incomplete_history_does_not_inflate_breadth(self):
        end=date(2026,12,24)
        labels={str(i):('test','directory',None) for i in range(24)}
        panel={s:{date(2026,12,10):(90,),date(2026,12,17):(99,),end:(100,)}
               for s in list(labels)[:10]}
        panel['10']={date(2026,12,17):(101,),end:(100,)}
        r=sector_rotation('US',panel,labels,{},end,7,interactive=True,universe=labels)
        self.assertEqual((r['universe_count'],r['valid'],r['matched']),(24,11,10))
        g=r['groups'][0]
        self.assertEqual((g['count'],g['current_count'],g['up_pct'],g['state']),(10,24,100,'仅观察'))
        self.assertEqual(len(g['gainers']),10)
        self.assertIsNone(g['high_breakouts'])
