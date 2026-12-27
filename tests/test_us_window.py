import unittest
from collections import Counter
from pathlib import Path
from datetime import date,datetime,timedelta
from tempfile import TemporaryDirectory
from modules.ingestion.us_window import normalize,save,overlay,calendar,NY

class USWindowTest(unittest.TestCase):
    def setUp(self):
        self.end=date(2026,12,24)
        self.days=list(calendar(self.end).values())
        self.raw=dict(code='TEST.OQ',stamp='2026-12-24T13:05:00-05:00',
                      bars=[[str(d),10,10,11,9] for d in self.days])
        self.panel={d:(10,1000,6,'original') for d in self.days[-4:]}

    def test_never_replace_a_bar_or_use_future_observations(self):
        row=normalize('TEST',self.raw,self.panel,self.end)
        t=datetime.fromisoformat(row['checked_at'])
        self.panel[self.days[3]]=(None,None,2,'conflict')
        with TemporaryDirectory() as tmp:
            save(Path(tmp),{'TEST':row})
            p={'TEST':self.panel}
            overlay(Path(tmp),p,self.end,t-timedelta(seconds=1),Counter())
            self.assertEqual(len(self.panel),5)
            overlay(Path(tmp),p,self.end,t,Counter())
            self.assertEqual(self.panel[self.days[3]][3],'conflict')
            self.assertEqual(self.panel[self.end][1],1000)
            self.assertIsNone(self.panel[self.days[0]][1])
            self.assertEqual(len(self.panel),60)

    def test_bad_inputs(self):
        for change in [dict(code='OTHER.N'),dict(stamp='2026-12-24T12:58:00-05:00'),
              dict(bars=self.raw['bars'][:-1]),dict(bars=self.raw['bars']*2)]:
            with self.assertRaises(ValueError):
                normalize('TEST',dict(self.raw,**change),self.panel,self.end)
        with self.assertRaisesRegex(ValueError,'insufficient'):
            normalize('TEST',self.raw,{self.end:self.panel[self.end]},self.end)
        self.panel[self.end]=(9.8,None)
        with self.assertRaisesRegex(ValueError,'conflict'):
            normalize('TEST',self.raw,self.panel,self.end)

    def test_yahoo_uses_close_not_adjusted_and_quarantines_splits(self):
        stamps=[datetime(d.year,d.month,d.day,9,30,tzinfo=NY).timestamp() for d in self.days]
        chart=dict(timestamp=stamps,meta=dict(symbol='TEST',instrumentType='EQUITY',currency='USD',
                   exchangeTimezoneName=NY.key),indicators=dict(quote=[dict(close=[10]*60,
                   low=[9]*60,high=[11]*60)],adjclose=[dict(adjclose=[8]*60)]))
        raw=dict(chart=chart,stamp=self.raw['stamp'])
        self.assertEqual(normalize('TEST',raw,self.panel,self.end)['prices'][str(self.end)],10)
        chart['events']=dict(splits={'a':dict(date=stamps[5])})
        with self.assertRaisesRegex(ValueError,'split'):
            normalize('TEST',raw,self.panel,self.end)

    def test_previous_cache_cannot_publish_intraday_or_validate_itself(self):
        d=date(2026,12,28)
        row=normalize('TEST',self.raw,self.panel,self.end)
        self.panel[d]=(11,120,6,'primary')
        with TemporaryDirectory() as tmp:
            save(Path(tmp),{'TEST':row})
            overlay(Path(tmp),{'TEST':self.panel},d,datetime(2026,12,28,14,tzinfo=NY),Counter())
            self.assertEqual(len(self.panel),5)
            self.panel[self.days[-2]]=(10,None,0,'secondary')
            self.panel[self.days[-3]]=(10,None,0,'secondary')
            overlay(Path(tmp),{'TEST':self.panel},d,datetime(2026,12,28,17,tzinfo=NY),Counter())
            self.assertEqual(len(self.panel),5)
