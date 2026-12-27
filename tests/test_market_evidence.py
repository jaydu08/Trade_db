from collections import Counter
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch, Mock
import json
import time

from modules.ingestion import sector_overlay as labels, session_amounts as cash
from modules.ingestion.listed_sectors import parse_labels
from modules.monitor import sector_rotation as rotation

DAY=date(2026,12,24)
NOW=datetime(2026,12,24,18,tzinfo=timezone.utc)


class TestMarketEvidence(TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)

    def test_fund_with_reused_exchange_code_and_unpriced_old_position(self):
        raw="""iShares Core MSCI Emerging Markets ETF
Fund Holdings as of,"Dec 24, 2026"
Ticker,Name,Sector,Asset Class,Exchange,Market Currency,Price
2268,XDC,Health Care,Equity,Hong Kong Exchanges And Clearing Ltd,HKD,8.68
2268,Former,Materials,Equity,Hong Kong Exchanges And Clearing Ltd,HKD,0.00
"""
        self.assertEqual(parse_labels('IEMG',raw)['labels'],{'02268':'医疗健康'})
        self.assertIsNone(parse_labels('IEMG',raw.replace('0.00','5.55'))['labels']['02268'])

    def test_vendor_must_match_local_session_exchange_price_and_type(self):
        good=dict(f12='XYZ',f13=105,f100='能源',f124=NOW.timestamp(),f14='Company',f2=1.12)
        get=lambda *rows:labels._quotes('US',{'XYZ'},DAY,{'XYZ':1.12},rows)
        self.assertEqual(get(good),{'XYZ':'能源'})
        for delta in (dict(f13=116),dict(f12='ABC'),dict(f2=1.11),dict(f14='XYZ Preferred Stock'),
                      dict(f124=NOW.timestamp()+86400),dict(f2='NaN')):
            self.assertFalse(get(dict(good,**delta)))
        self.assertFalse(get(good,dict(good,f13=106)))
        a=dict(symbol='0700.HK',exchange='HKG',quoteType='EQUITY',sector='Technology',isYahooFinance=True)
        self.assertEqual(labels._yahoo('HK','00700',[a]),'信息技术')
        for change in (dict(quoteType='ETF'),dict(exchange='NYQ'),dict(symbol='0701.HK')):
            self.assertIsNone(labels._yahoo('HK','00700',[dict(a,**change)]))

    def test_subcent_us_close_needs_agreement(self):
        row=dict(f12='XYZ',f13=105,f100='金融',f124=NOW.timestamp(),f14='Company',f2=1.115)
        response=Mock()
        profile=dict(symbol='XYZ',exchange='NYQ',quoteType='EQUITY',sector='Technology',isYahooFinance=True)
        response.json.side_effect=[dict(data=dict(diff=[row])),dict(quotes=[profile]),
                                   dict(data=dict(diff=[row])),dict(quotes=[dict(profile,sector='Financial Services')])]
        with patch.object(labels.requests,'get',return_value=response),patch.object(time,'sleep'):
            query=lambda:labels._supplement('US',{'XYZ':1.12},DAY,time.monotonic()+10)
            self.assertFalse(query())
            self.assertEqual(query()['XYZ'][:2],['金融',labels.YF])

    def test_cache_cannot_change_frozen_signals_or_leak_to_earlier_cutoffs(self):
        with patch.object(labels,'catalog',return_value={}),patch.object(labels,'_supplement',
                return_value={'00001':['金融',labels.EM,str(DAY)]}) as remote:
            before=datetime.now(timezone.utc)-timedelta(seconds=1)
            added=labels.refresh(self.root,'HK',DAY,{'00001':2.5},{})
            self.assertFalse(labels.read(self.root,'HK',DAY,before))
            self.assertFalse(labels.read(self.root,'US',DAY))
            self.assertEqual(labels.refresh(self.root,'HK',DAY,{},{}),added)
            self.assertEqual(remote.call_count,1)
            rows=[dict(symbol='00001',sector=None,trend_score=90),dict(symbol='00001',sector='工业')]
            labels.add_labels(rows,added)
            self.assertEqual((rows[0]['trend_score'],rows[0]['sector'],rows[1]['sector']),(90,'金融','工业'))
        for delta in (-1,1):
            self.assertFalse(labels.verified('HK',labels.EM,str(DAY+timedelta(days=delta)),DAY))
        self.assertFalse(labels.verified('HK','iShares IWM',str(DAY),DAY))
        self.assertTrue(labels.verified('HK','iShares IXUS',str(DAY),DAY))

    def test_cash_priority_cutoff_and_no_invented_bars(self):
        m='HK'
        before=datetime.now(timezone.utc)-timedelta(seconds=1)
        cash.store(self.root,m,DAY,{'00001':(3,88)},cash.EM_SOURCE,full=False)
        cash.store(self.root,m,DAY,{f'{n:05d}':(3,90) for n in range(1,5)},cash.PRIMARY[m],full=False)
        self.assertFalse(cash.lookup(self.root,m,[DAY],['00001'],before))
        panel={'00001':{DAY:(3,None,6,'price')},'00002':{DAY:(4,None,6,'price')},
               '00003':{DAY:(3,15,6,'price')},'00004':{}}
        quality=Counter()
        cash.overlay(self.root,m,panel,[DAY],None,quality)
        self.assertEqual(panel['00001'][DAY][:5],(3,90,6,'price',cash.PRIMARY[m]))
        self.assertIsNone(panel['00002'][DAY][1])
        self.assertEqual(panel['00003'][DAY][1],15)
        self.assertFalse(panel['00004'])
        self.assertEqual(quality['amount_close_mismatch'],1)
        self.assertFalse(cash.complete_days(self.root,m))

    def test_no_repeat_collection_and_rotation_counts(self):
        rows={f'{s:05d}':(10,100) for s in range(1,1002)}
        with patch.object(cash.hk_turnover,'fetch',return_value=rows) as fetch:
            self.assertEqual(cash.collect(self.root,'HK',[DAY]),{str(DAY):1001})
            self.assertEqual(cash.collect(self.root,'HK',[DAY]),{})
            self.assertEqual(fetch.call_count,1)
        base=rotation.period_base('HK',DAY,7)
        prior=rotation.period_base('HK',base,7)
        panel={f'{i:05d}':{DAY:(10,None,2,'P'),base:(9,200,2,'P'),prior:(8,90,2,'P')} for i in range(1,12)}
        cash.overlay(self.root,'HK',panel,[DAY],None,Counter())
        sectors={s:('金融',labels.EM,str(DAY)) for s in panel}
        v=rotation.sector_rotation('HK',panel,sectors,{},DAY,7)
        self.assertEqual(v['paired_amount_count'],v['paired_amount_eligible'])
        self.assertEqual(v['amount_observations_by_source'],{cash.PRIMARY['HK']:11,'existing_panel':11})
        self.assertEqual(v['groups'][0]['amount_share_pct'],100)

    def test_background_retry_never_replaces_first_observation(self):
        a=['金融',labels.EM,str(DAY)]
        b=['能源',labels.EM,str(DAY)]
        with patch.object(labels,'catalog',return_value={}),patch.object(labels,'_supplement',
                side_effect=[{'00001':a},{'00002':b}]) as remote:
            prices={'00001':1,'00002':2}
            labels.refresh(self.root,'HK',DAY,prices,{})
            path=labels._path(self.root,'HK',DAY)
            part=json.loads(path.read_text())
            part['checked_at']=(datetime.now(timezone.utc)-timedelta(hours=1)).isoformat()
            path.write_text(json.dumps(part))
            original=path.read_bytes()
            cutoff=datetime.now(timezone.utc)-timedelta(minutes=2)
            self.assertTrue(labels.due(self.root,'HK',DAY))
            labels.refresh(self.root,'HK',DAY,prices,{})
            self.assertEqual(original,path.read_bytes())
            self.assertEqual(remote.call_args.args[1],{'00002':2})
            self.assertFalse(labels.due(self.root,'HK',DAY))
            self.assertEqual(labels.read(self.root,'HK',DAY,cutoff),{'00001':a})
            self.assertEqual(labels.read(self.root,'HK',DAY),{'00001':a,'00002':b})
