"""Split and point-in-time regressions with synthetic offline histories."""
from collections import Counter,defaultdict
from datetime import date,datetime,timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from modules.monitor import adjusted_ranking as adj, adjustment_sources as src
from modules.monitor import slow_trend as st,market_board as mb
from modules.monitor.trend_follow import attach

DAY=date(2026,12,24)
NOW=datetime.fromisoformat('2026-12-24T18:30:00+08:00')


class AdjustedRanks(TestCase):
    def setUp(self):
        temp=TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.syms=[f'{i:05d}' for i in range(100,140)]
        self.factors={s:dict(market='HK',symbol=s,source=src.SOURCES['HK'],session_date=str(DAY),
                        checked_at=f'{DAY}T10:00:00+08:00',
                        factors=[['2026-01-06',.125,0.],[str(DAY),1.,0.]]) for s in self.syms}
        src._save(self.root,'HK',DAY,self.factors)
        self.raw={s:{DAY-timedelta(days=3):(800,300,4,'data'),DAY:(110,400,4,'data')} for s in self.syms}
        self.inputs=(self.raw,defaultdict(set),{},{},{},{},Counter(),{})

    def test_split_first_then_sanity_gate(self):
        inp=adj.panel_view(self.root,'HK',DAY,self.inputs,cutoff=NOW)
        self.assertIs(adj.panel_view(self.root,'HK',DAY,inp),inp)
        board=mb.close_board(self.root,'HK',DAY,3,10,inp)
        self.assertEqual(board['meta']['HK']['price_basis'],'qfq')
        self.assertEqual(board['markets']['HK'][0]['return_pct'],10)
        self.assertEqual(self.raw['00100'][DAY-timedelta(days=3)][0],800)
        self.assertEqual(inp[0]['00100'][DAY-timedelta(days=3)][:2],(100,300))
        self.assertEqual(board['markets']['HK'][0]['amount'],400)
        self.assertEqual(board['markets']['HK'][0]['price'],110)

    def test_thin_coverage_and_cutoff(self):
        inp=adj.panel_view(self.root,'HK',DAY,self.inputs,cutoff=NOW.replace(hour=9))
        self.assertEqual(inp[6]['missing_adjustment'],40)
        self.assertTrue(mb.close_board(self.root,'HK',DAY,3,10,inp)['stale'])
        data=dict(market='HK',rows=[dict(symbol=s,name=s,prices=[200]*60) for s in self.syms],counts={})
        with self.assertRaisesRegex(ValueError,'too few verified'):
            adj.prepare(self.root,data,DAY+timedelta(days=4))

    def test_slow_prices_and_original_units(self):
        data=dict(market='HK',session_date=str(DAY),counts=dict(pool=40,quotes=40,sampled=40),
                  rows=[dict(symbol=s,name=s,sector='工业',prices=[800]*59+[110],cap=500,
                             amount=400,volume=[400]*60) for s in self.syms])
        adj.prepare(self.root,data,DAY)
        self.assertTrue(data['rows'][0]['volume_break'])
        self.assertEqual(data['rows'][0]['prices'][-2],800)
        self.assertEqual(st.features(data)[0]['liquidity'],320000)
        self.assertAlmostEqual(st.features(data)[0]['return_60d'],10)
        board=st.rank(data,None,frozen_proofs={})
        self.assertFalse(any('放量滞涨' in sig['tags'] for sig in board['signals']))
        self.assertEqual(board['price_basis'],'qfq')

    def test_live_and_closed_quotes(self):
        now=NOW.replace(hour=11)
        completed=DAY-timedelta(days=1)
        for series in self.raw.values():
            del series[DAY]
            series[completed]=(800,900,4,'test')
        quotes={s:dict(symbol=s,price=110,volume=10,timestamp=f'{DAY} 11:23:00',session_scope='regular')
                for s in self.syms}
        quotes[self.syms[0]]['timestamp']=f'{completed} 11:00:00'
        with patch.object(mb,'load_panel',return_value=self.inputs),patch(
                'modules.ingestion.tencent_quote.fetch_quotes',return_value=quotes):
            view=mb.quote_board(self.root,'HK',3,10,now)
        self.assertEqual(view['meta']['HK']['counts']['valid'],39)
        self.assertEqual(view['markets']['HK'][0]['return_pct'],10)
        with patch.object(mb,'board',return_value={'markets':{}}) as closed:
            self.assertEqual(mb.quote_board(self.root,'HK',3,10,NOW)['price_mode'],'last_close')
            closed.assert_called_once()

    def test_intraday_rejects_thin_pool(self):
        now=NOW.replace(hour=11)
        for series in self.raw.values():
            del series[DAY]
            series[DAY-timedelta(days=1)]=(800,900,4,'test')
        quotes={s:dict(symbol=s,price=110,volume=10,timestamp=f'{DAY} 11:23:00',session_scope='regular')
                for s in self.syms[:15]}
        with patch.object(mb,'load_panel',return_value=self.inputs),patch(
                'modules.ingestion.tencent_quote.fetch_quotes',return_value=quotes) as fetch:
            view=mb.quote_board(self.root,'HK',3,10,now)
            self.assertTrue(view['stale'])
            self.assertEqual(view['markets']['HK'],[])
            self.assertEqual(view['meta']['HK']['counts']['live_quotes'],15)
            mb.quote_board(self.root,'HK',7,30,now)
            fetch.assert_called_once()

    def test_no_volume_signal_across_split(self):
        bars=dict(symbol='00100',name='test',prices=[800]*24+[110],volume=[200]*24+[1600])
        data=dict(market='HK',session_date=str(DAY),rows=[],observed=[],price_basis='qfq')
        board=dict(signals=[],counts={},items=[],jump=[],swing=[])
        with patch('modules.monitor.trend_follow.targets',return_value=([],['00100'])),patch(
                'modules.monitor.follow_sources.paths',return_value={'00100':bars}),patch(
                'modules.monitor.trend_follow.archived_paths',return_value={}):
            attach(self.root,data,DAY,board)
        self.assertEqual(data['follow_results']['00100']['coverage'],'price_only')
        self.assertEqual(data['follow_results']['00100']['return_5s'],10)
        self.assertNotIn('趋势破坏',data['follow_results']['00100']['tags'])

    def test_auction_extension_requires_hkex_confirmation(self):
        for end,hour in ((DAY,12),(DAY-timedelta(days=1),16)):
            old=dict(prices=[800]*60,volume=[400]*60)
            q=dict(timestamp=f'{end} {hour}:08:55',volume=23,prev_close=800,price=810)
            self.assertIsNone(st.extend(old,q,'HK',end))
            q['hkex_close_verified']=True
            self.assertEqual(st.extend(old,q,'HK',end)[0][-1],810)
            q['timestamp']=f'{end} {hour}:07:59'
            self.assertIsNone(st.extend(old,q,'HK',end))

    def test_forward_uses_exit_vintage_once(self):
        batch=[dict(prices={'00100':800.,'00101':100.}), dict(prices={'00100':110.,'00101':110.},
                factor_vintage={'00100':self.factors['00100']})]
        sample=adj.adjust_window(batch,[DAY-timedelta(days=1),DAY],set(self.syms))
        self.assertEqual(sample[0]['prices'],{'00100':100.})
        self.assertEqual(sample[0]['gaps']['00101'],'adjustment_missing')
        self.assertEqual(batch[0]['prices']['00100'],800)
        self.assertEqual(sample[-1]['prices'],{'00100':110.})
