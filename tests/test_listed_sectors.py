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
        self.assertIsNone(board['markets']['US'][0]['sector_excess_pp'])
        self.assertEqual(board['markets']['US'][0]['peer_count'],4)

    def test_return_benchmark_and_peer_ties(self):
        from modules.monitor.market_board import peer_stats
        self.assertEqual(peer_stats([-2,0,0,0,3,10],0),(0,40))
        self.assertEqual(peer_stats([-2,-1,0,1,2,3],3),(0,100))
        end=date(2026,12,24)
        base=date(2026,12,17)
        panel={s:{base:(100,1,2,'data'),end:(110-i,10000*i+1,2,'data')} for i,s in enumerate('ABCDEFGHIJ')}
        groups={s:('工业','fixture',str(end)) for s in panel}
        seed=defaultdict(set)
        seed['B']={date(2026,12,n) for n in (18,21,22,23)}
        board=close_board(None,'US',end,7,100,(panel,seed,{},{},groups,{},Counter(),{}))
        top=board['markets']['US'][0]
        self.assertEqual((top['symbol'],top['trend_score'],top['sector_excess_pp']),('A',95,5))
