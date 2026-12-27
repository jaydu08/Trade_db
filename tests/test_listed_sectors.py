import unittest

from modules.ingestion.listed_sectors import apply_labels, parse_labels
from modules.monitor.market_board import close_board
from datetime import date
from collections import Counter,defaultdict


class TestListedSectors(unittest.TestCase):
    def test_hk_identity(self):
        rows='''iShares MSCI China ETF
Fund Holdings as of,"Dec 24, 2026"
Ticker,Name,Sector,Asset Class,Exchange,Market Currency
700,T,Communication,Equity,Hong Kong Exchanges And Clearing Ltd,HKD
700,T,Financials,Equity,Shanghai Stock Exchange,CNY
T,T,Communication,Equity,NYSE,USD
123,T,Communication,Derivative,Hong Kong Exchanges And Clearing Ltd,HKD
'''
        self.assertEqual(parse_labels('MCHI',rows)['labels'],{'00700':'通信服务'})
        with self.assertRaises(ValueError):
            parse_labels('ITOT',rows)

    def test_future_and_conflicting_classifications(self):
        data=dict(rows=[dict(symbol='00700'),dict(symbol='00001')],counts={},session_date='2026-12-24')
        s={'EWH':dict(asof='2026-12-24',labels={'00001':'工业'}),
           'MCHI':dict(asof='2026-12-23',labels={'00001':'能源','00700':'通信服务'}),
           'IEMG':dict(asof='2026-12-25',labels={'00700':'工业'})}
        apply_labels(data,s)
        self.assertEqual(data['counts']['classified'],1)
        self.assertEqual(data['rows'][0]['sector'],'通信服务')
        self.assertIsNone(data['rows'][1]['sector'])
        data['session_date']='2027-01-07'
        apply_labels(data,s)
        self.assertEqual(data['counts']['classified'],0)

    def test_sector_comparison_includes_losers(self):
        end=date(2026,12,24)
        base=date(2026,12,17)
        panel={}
        sectors={}
        for i,symbol in enumerate('ABCDEFGHIJ'):
            panel[symbol]={base:(100,100,2,'data'),end:(100+[10,5,2,-1,-3,1,-1,-1,-1,-1][i],100,2,'data')}
            sectors[symbol]=('工业' if i<5 else '信息技术','fixture',str(end))
        board=close_board(None,'US',end,7,100,(panel,defaultdict(set),{},{},sectors,{},Counter(),{}))
        self.assertEqual(board['meta']['US']['sector_leaders'],[dict(name='工业',count=5,up=3,median_pct=2)])
        self.assertEqual(board['markets']['US'][0]['sector_excess_pp'],8)
