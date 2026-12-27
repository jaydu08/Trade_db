from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from modules.monitor import trend_follow, trend_stages as ts, forward_book as fb
from modules.monitor import slow_trend as slow
from modules.monitor.equity_signals import recent
from modules.monitor.catalyst_service import _extract_us_ticker
from modules.monitor.industry_intel import _candidate_symbols, _finnhub_candidates

END=date(2026,12,25)


def universe():
    return dict(market='CN',session_date=str(END),counts=dict(sampled=40,pool=40,quotes=40),
                rows=[dict(symbol=str(600000+i),name='样本',sector='同行',cap=4000,amount=1e9,
                           prices=[100*(1+(i+8)/10000)**t for t in range(60)],volume=[10000+i]*60,
                           cash_observed=[1e8+i*1e6]*40) for i in range(40)])


class StrategyV7(unittest.TestCase):
    def test_evidence_and_size_do_not_reward(self):
        data=universe()
        a=slow.rank(data,None,frozen_proofs={})
        first=a['items'][0]
        self.assertEqual(first['symbol'],'600039')
        data['rows'][-1]['cash_observed']=[1e8+12e6]*40
        b=slow.rank(data,None,frozen_proofs={'600039':dict(delta=-4,key='fund_holding',source='demo',asof=str(END))})
        self.assertEqual(first['trend_score'],b['items'][0]['trend_score'])
        self.assertFalse(b['items'][0]['inst_used'])
        self.assertEqual(first['peer_wins_4w'],4)
        self.assertEqual(first['peer_count'],39)
        self.assertIsNone(first['defense_pp'])
        self.assertEqual(first['change'],'unknown')

    def test_segments_and_other_peers_only(self):
        data=universe()
        data['rows'][0]['prices']=[100]*40+[110]*20
        for row in data['rows'][:5]:
            row['sector']='too small'
        rows=slow.features(data)
        ts.paths(data,rows)
        self.assertEqual(rows[0]['prior_39s_pct'],0)
        self.assertAlmostEqual(rows[0]['return_20s_pct'],10)
        self.assertIsNone(rows[0]['peer_excess_5s_pp'])
        data['rows'][-1]['volume'][-1]=0
        self.assertEqual(len(slow.features(data)),39)

    def test_real_pullback_history_required(self):
        p=[100.]*56+[104,103,102,108]
        v=[100]*59+[200]
        self.assertNotIn('回调转强',ts.phase(p,v,False))
        self.assertIn('回调转强',ts.phase(p,v,False,['趋势回调']))
        self.assertNotIn('回调转强',ts.phase(p,[100]*60,False,['趋势回调']))
        self.assertNotIn('回调转强',ts.phase(p,None,False,['趋势回调']))

    def test_breakout_uses_most_recent_level(self):
        p=[100.]*56+[101.,110.,112.,103.]
        self.assertIn('突破失败',ts.phase(p,None,True,['趋势启动']))
        self.assertNotIn('突破确认',ts.phase(p,None,True,['趋势启动']))
        p[-1]=113
        self.assertIn('突破确认',ts.phase(p,None,True,['趋势启动']))
        self.assertNotIn('突破确认',ts.phase(p,None,True))
        self.assertIn('趋势破坏',ts.phase([100.]*23+[99.,92.],None,True))
        self.assertNotIn('趋势破坏',ts.phase([100.]*20+[95.,94.,93.,92.,91.],None,True))

    def test_theme_and_defense_require_fixed_windows(self):
        data=universe()
        for i,row in enumerate(data['rows']):
            row['sector']='扩散组' if i<6 else '退潮组' if i<12 else '平缓组'
            row['prices']=[100.]*49+[100.-.1*j for j in range(5)]+(
                [99.]*5+[110.] if i<6 else [110.]*5+[90.] if i<12 else [100.]*6)
        rows=slow.features(data)
        themes={r['sector']:r for r in ts.paths(data,rows)}
        self.assertEqual(themes['扩散组']['state'],'扩散')
        self.assertEqual(themes['退潮组']['state'],'退潮')
        self.assertEqual(themes['扩散组']['new_high_pct'],100)
        self.assertIsNotNone(rows[0]['defense_pp'])

    def test_stable_pool_has_room_for_arrivals(self):
        liquid=[str(i) for i in range(400)]
        with TemporaryDirectory() as tmp:
            win=slow.sessions('CN',END,21)[:-1]
            values={(s,str(d)):(2,100,'test','date') for d in win for s in liquid[-260:]}
            with patch('modules.ingestion.session_amounts.lookup',return_value=values):
                selected=trend_follow.stable_sample(liquid,None,'CN',END,Path(tmp))
        self.assertEqual(len(set(selected)),360)
        self.assertIn('399',selected)
        self.assertIn('0',selected)
        self.assertNotIn('120',selected)

    def test_public_alumni_and_private_focus(self):
        data=universe()
        board=slow.rank(data,None,frozen_proofs={})
        prices=[100.]*23+[99.,92.]
        extra={s:dict(symbol=s,name='sample',coverage='price_only',prices=prices,volume=None)
               for s in ['601111','602222']}
        with TemporaryDirectory() as tmp,patch.object(trend_follow,'targets',return_value=(['601111'],['602222'])), \
                patch.object(trend_follow,'archived_paths',return_value=extra):
            trend_follow.attach(Path(tmp),data,END,board)
        self.assertIn('趋势破坏',data['follow_results']['601111']['risk_flags'])
        self.assertNotIn('601111',str(board))
        self.assertIn('602222',[x['symbol'] for x in board['signals']])
        self.assertNotIn('602222',data['observed'])
        self.assertEqual(board['counts']['tracked_missing'],0)

    def test_gap_and_onset_are_not_interchangeable(self):
        data=universe()
        day=slow.sessions('CN',END,2)[0]
        sym='600039'
        with TemporaryDirectory() as tmp:
            folder=Path(tmp)
            fb.freeze(folder,dict(data,session_date=str(day),observed=[sym],signals=[]),
                      dict(generated_at=str(day)),[])
            tracks=recent(folder,data)
        self.assertIn(sym,tracks['previous'])
        self.assertNotIn(sym,tracks['complete_5s'])
        data.update(tracking=tracks,observed=[sym],signals=[dict(symbol=sym,tags=['独立走强'],new_tags=['独立走强'])])
        book=dict(data=data,candidates=[])
        self.assertNotIn('onset:独立走强',fb._groups(book))
        tracks['complete_5s']=[sym]
        self.assertEqual(fb._groups(book)['onset:独立走强'],[sym])

    def test_alert_suppression_and_cutoff(self):
        import json
        rows=[dict(symbol=str(i),new_tags=['回调转强'],change='new',return_5s=3,risk_flags=[]) for i in range(9)]
        rows[0]['change']='unknown'
        rows[1]['risk_flags']=['行业退潮']
        b=dict(signals=rows)
        book=dict(version=slow.VERSION,publication=True,data=dict(tracking=dict(cooldown={'2':['回调转强']})))
        with TemporaryDirectory() as tmp,patch.object(fb,'frozen_session',return_value=book) as load, \
                patch.object(fb,'publication',return_value=(b,{})):
            folder=Path(tmp)/'data/slow_trend'
            folder.mkdir(parents=True)
            (folder/'US.json').write_text(json.dumps(b))
            lines=ts.digest(Path(tmp),'US',END)
            self.assertEqual(load.call_args.args[2],END-timedelta(days=1))
            self.assertEqual(len(lines),5)
            self.assertTrue(lines[2].startswith('· 3 '))
            self.assertEqual(ts.digest(Path(tmp),'US',END+timedelta(days=1)),[])

    def test_class_shares_never_link_to_wrong_company(self):
        self.assertEqual(_extract_us_ticker({'symbol':'106.BRK.B'}),'BRK.B')
        self.assertNotIn('B',_candidate_symbols('BRK.B','US'))
        self.assertEqual(_finnhub_candidates('106.BRK.B','US'),['BRK.B'])
