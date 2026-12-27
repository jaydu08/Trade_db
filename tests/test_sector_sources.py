from datetime import date
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import requests

from modules.ingestion import sector_sources as src


DAY = date(2026,12,24)
CSV = '''iShares Core MSCI Total International Stock ETF
Fund Holdings as of,"Dec 24, 2026"
Ticker,Name,Sector,Asset Class,Exchange,Market Currency
ALFA,One,Information Technology,Equity,NASDAQ,USD
700,One,Communication Services,Equity,Hong Kong Exchanges And Clearing Ltd,HKD
700,One,Energy,Equity,Hong Kong Exchanges And Clearing Ltd,USD
999,Two,Real Estate,Equity,Shenzhen Stock Exchange,HKD
BETA,Two,Health Care,Equity,London Stock Exchange,USD
GAMA,Three,Industrials,Equity,NYSE,CAD
BRK A,Berkshire,Financials,Equity,NYSE,USD
BRK B,Berkshire,Financials,Derivative,NYSE,USD
ACME,Acme,Industrials,Equity,NYSE,USD
ACME,Acme,Materials,Equity,NYSE,USD
'''


def fund(name,us=None,hk=None,day=DAY):
    return dict(fund=name,asof=str(day),labels={'US':us or {},'HK':hk or {}})


class SupplementarySectors(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)

    def original(self, name, labels):
        (self.folder/f'{name}.sectors.json').write_text(json.dumps(
            dict(asof=str(DAY),checked_session=str(DAY),labels=labels)))

    def test_local_listing_currency_and_issuer_do_not_cross_join(self):
        report = src._parse('IXUS', CSV)
        self.assertEqual(report['asof'],str(DAY))
        self.assertEqual(report['labels']['HK'],{'00700':'通信服务'})
        self.assertEqual(report['labels']['US'],{'ALFA':'信息技术','BRK.A':'金融','ACME':None})
        with self.assertRaises(ValueError):
            src._parse('IWC',CSV)
        with self.assertRaises(ValueError):
            src._parse('IXUS',CSV.replace('Market Currency','Currency'))
        with self.assertRaises(ValueError):
            src._parse('IXUS',CSV.replace('Fund Holdings as of','Date'))

    def test_primary_agreement_priority_and_all_conflicts(self):
        self.original('ITOT',{'A':'能源','B':'金融'})
        extra = {
            'IWM':fund('IWM',{'A':'能源','B':'能源','C':'能源','D':'工业','F':None}),
            'IWC':fund('IWC',{'C':'金融','D':'工业','F':'金融'},day=date(2026,12,22)),
            'IWV':fund('IWV',{'E':'工业'},day=date(2026,12,25)),
            'IXUS':fund('IXUS',{'G':'工业'},day=date(2026,12,13)),
        }
        conflicts = set()
        with patch.object(src,'_download',side_effect=extra.__getitem__):
            result = src.catalog('US',DAY,self.folder,conflicts=conflicts)
        self.assertEqual(result,{'D':['工业','iShares IWM',str(DAY)]})
        self.assertEqual(conflicts,{'B','C','F'})
        self.assertIn(result['D'][1],src.SOURCES['US'])

    def test_primary_conflict_not_resurrected_by_secondary(self):
        self.original('MCHI',{'02268':'工业'})
        self.original('IEMG',{'02268':'医疗健康'})
        conflicts = set()
        with patch.object(src,'_download',side_effect=lambda name:fund(name,hk={'02268':'工业'})):
            self.assertFalse(src.catalog('HK',DAY,self.folder,conflicts=conflicts))
        self.assertEqual(conflicts,{'02268'})

    def test_cached_both_venues_outage_and_expiry(self):
        report = src._parse('IXUS',CSV)
        with patch.object(src,'_download',return_value=report) as fetch:
            self.assertEqual(src._obtain(self.folder,'IXUS',DAY)['labels'],report['labels'])
            self.assertEqual(src._obtain(self.folder,'IXUS',DAY)['labels'],report['labels'])
            self.assertEqual(fetch.call_count,1)
        with patch.object(src,'_download',side_effect=requests.Timeout):
            self.assertEqual(src.catalog('HK',date(2027,1,3),self.folder),
                             {'00700':['通信服务','iShares IXUS',str(DAY)]})
            self.assertFalse(src.catalog('HK',date(2027,1,4),self.folder))
            self.assertFalse(src.catalog('HK',date(2026,12,23),self.folder))
            self.assertFalse(src.catalog('CN',DAY,self.folder))
