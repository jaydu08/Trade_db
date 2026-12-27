"""Offline fixtures for the signal-date cohorts and unadjusted-price safeguards."""
from datetime import date, datetime, time
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from modules.monitor import forward_book as fb


def row(symbol, price=100, *, cap=100, amount=1000, sector='工业'):
    return dict(symbol=symbol, sector=sector, prices=[price], cap=cap, amount=amount, volume=[20])


class ForwardCohorts(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.base = Path(folder.name)
        self.days = [date(2026,12,7)]
        for _ in range(12):
            self.days.append(fb.next_session('CN',self.days[-1]))
        no_network = patch.object(fb,'fetch_quotes',side_effect=AssertionError('no quotes in research'))
        self.fetch = no_network.start()
        self.addCleanup(no_network.stop)

    def put(self, i, rows, *, picks='', old='B', tags='', revision='units-2', obsolete=False):
        day = self.days[i]
        data = dict(market='CN', session_date=str(day), rows=rows, legacy=list(old),
                    signals=[dict(symbol=s,tags=['趋势启动']) for s in tags])
        generated = datetime.combine(day,time(16),fb.BJT).isoformat()
        candidates = [dict(symbol=s,profile='steady') for s in picks]
        path = self.base/'research'/'CN'/f'{day}.{fb.VERSION}.json.gz'
        if obsolete:
            path.parent.mkdir(exist_ok=True,parents=True)
            with gzip.open(path,'wt') as file:
                json.dump(dict(version=fb.VERSION,generated_at=generated,data=data,candidates=candidates),file)
        else:
            data['methods_revision'] = revision
            fb.freeze(self.base,data,dict(generated_at=generated),candidates)
        return path

    def test_signal_date_log_distance_matching_is_fixed_and_untriggered(self):
        rows = [row('A'),row('B'),row('C'),row('D'),row('E',amount=2000),row('F',amount=2000),
                row('G',sector='能源'),row('H',cap=201),row('I',amount=3001),row('J',sector='')]
        cash = dict(cash_observed=[1000],cash_provider=['test'],cash_checked_at=['2026-12-07T08:00:00Z'])
        rows[0].update(cash)
        path = self.put(0,rows,picks='AD',tags='C')
        signal = fb._read(path)['data']
        self.assertEqual({k:signal['rows'][0][k] for k in cash},cash)
        self.assertEqual(signal['controls']['steady'],{'A':'E','D':'F'})
        self.assertEqual(signal['controls']['tag:趋势启动'],{'C':'E'})
        self.assertEqual(signal['methods_revision'],'units-2')
        original = path.read_bytes()
        self.put(0,[row('NEW')],picks='NEW')
        self.assertEqual(path.read_bytes(),original)
        self.put(1,[row(c) for c in 'ABCDEGHIJ'])
        self.put(2,[row(c,110) for c in 'ABCDEFGHIJ'])
        stats = fb.evaluate(self.base,'CN',1)['groups']
        self.assertEqual(stats['steady']['matched_members'],2)
        self.assertEqual(stats['steady']['matched_control_pairs'],0)
        self.assertIsNone(stats['steady']['matched_control_excess_pp'])
        self.assertEqual(stats['steady']['mean_return_pct'],10)
        self.assertEqual(stats['tag:趋势启动']['matched_control_pairs'],1)
        self.fetch.assert_not_called()

    def test_match_only_post_feature_universe_even_if_raw_peer_is_closer(self):
        rows = [row('A'),row('B'),row('C'),row('D',cap=130)]
        for i,(universe,expected) in enumerate([(['A','B','D'],{'A':'D'}),([],{}),(['C','D'],{})]):
            day = self.days[i]
            data = dict(market='CN',session_date=str(day),rows=rows,legacy=['B'],
                        control_universe=universe)
            generated = datetime.combine(day,time(16),fb.BJT).isoformat()
            fb.freeze(self.base,data,dict(generated_at=generated),[dict(symbol='A',profile='steady')])
            frozen = fb._read(self.base/'research'/'CN'/f'{day}.{fb.VERSION}.json.gz')['data']
            self.assertEqual(frozen['control_universe'],universe)
            self.assertEqual(frozen['controls']['steady'],expected)

    def test_partial_initial_match_compares_only_its_own_frozen_subset(self):
        self.put(0,[row('A'),row('B'),row('C'),row('D',sector='能源')],picks='AD')
        self.put(1,[row(c) for c in 'ABCD'])
        self.put(2,[row('A',110),row('B',107),row('C',104),row('D',120)])
        g=fb.evaluate(self.base,'CN',1)['groups']['steady']
        self.assertEqual((g['matched_members'],g['match_eligible_members']),(1,2))
        self.assertEqual(g['mean_return_pct'],15)
        self.assertEqual(g['matched_control_excess_pp'],6)
        self.assertEqual(g['non_overlapping_matched_control_pairs'],1)
        self.assertEqual(g['non_overlapping_matched_control_excess_pp'],6)

    def test_missing_unmatched_exit_keeps_frozen_pairs_but_not_whole_portfolio(self):
        self.put(0,[row('A'),row('B'),row('C'),row('D',sector='能源')],picks='AD')
        self.put(1,[row(c) for c in 'ABCD'])
        self.put(2,[row('A',110),row('B',107),row('C',102)])
        g=fb.evaluate(self.base,'CN',1)['groups']['steady']
        self.assertEqual((g['complete'],g['incomplete'],g['non_overlapping']),(0,1,0))
        self.assertIsNone(g['mean_return_pct'])
        self.assertIsNone(g['non_overlapping_net_scenarios_pct']['20'])
        self.assertIsNone(g['reference_excess_pp'])
        self.assertEqual(g['non_overlapping_scheduled'],1)
        for key in ('','non_overlapping_'):
            self.assertEqual(g[key+'matched_control_pairs'],1)
            self.assertEqual(g[key+'matched_control_excess_pp'],8)
        self.assertEqual(g['by_revision']['units-2']['non_overlapping_matched_control_excess_pp'],8)

    def test_missing_paired_member_cannot_shift_the_nonoverlap_calendar(self):
        # [1,3] is reserved first. Even though its exit price is missing,
        # [2,4] stays outside the calendar. No substitution or reweighting.
        self.put(0,[row('A'),row('B'),row('C')],picks='A')
        self.put(1,[row('A'),row('B'),row('C')],picks='A')
        self.put(2,[row('A'),row('B'),row('C')])
        self.put(3,[row('B'),row('C')])
        self.put(4,[row('A',110),row('B'),row('C',102)])
        g=fb.evaluate(self.base,'CN',2)['groups']['steady']
        self.assertEqual(g['matched_control_pairs'],1)
        self.assertEqual(g['matched_control_excess_pp'],8)
        self.assertEqual((g['non_overlapping_scheduled'],g['non_overlapping']),(1,0))
        self.assertEqual(g['non_overlapping_matched_control_pairs'],0)
        self.assertIsNone(g['non_overlapping_matched_control_excess_pp'])

    def test_same_disjoint_windows_for_net_and_paired_excess(self):
        # Signal dates 0 and 2 correspond to [1,3] and [3,5]. Signal 1 overlaps.
        for i, (asset, old, control) in enumerate([(99,99,99),(100,100,100),(90,100,100),
                                                   (110,104,101),(125,111,110),(132,104,103.02)]):
            self.put(i,[row('A',asset),row('B',old),row('C',control)],
                     picks='A' if i<=2 else '',obsolete=(i==0))
        g=fb.evaluate(self.base,'CN',2)['groups']['steady']
        self.assertEqual((g['complete'],g['non_overlapping']),(3,2))
        self.assertEqual(g['non_overlapping_mean_pct'],15)
        self.assertEqual(g['non_overlapping_net_scenarios_pct'],{'0':15,'20':14.8,'50':14.5})
        self.assertEqual(g['non_overlapping_reference_pairs'],2)
        self.assertEqual(g['non_overlapping_reference_excess_pp'],13)
        self.assertEqual(g['non_overlapping_same_pool_excess_pp'],0)
        self.assertEqual(g['non_overlapping_matched_control_pairs'],1)
        self.assertEqual(g['non_overlapping_matched_control_excess_pp'],18)
        self.assertEqual(g['by_revision']['legacy']['complete'],1)
        self.assertEqual(g['by_revision']['legacy']['match_eligible_members'],0)
        self.assertIsNone(g['by_revision']['legacy']['matched_control_excess_pp'])
        self.assertEqual(g['by_revision']['units-2']['complete'],2)
        self.assertEqual(g['by_revision']['units-2']['matched_control_pairs'],2)
        json.dumps(g,allow_nan=False)

    def test_price_jump_quarantines_full_portfolio_even_if_endpoint_recovers(self):
        self.put(0,[row('A'),row('B'),row('C')],picks='A')
        self.put(1,[row('A'),row('B'),row('C')])
        self.put(2,[row('A',50),row('B',104),row('C')])
        self.put(3,[row('A',100),row('B',104),row('C')])
        result=fb.evaluate(self.base,'CN',2)
        self.assertEqual((result['complete'],result['incomplete']),(0,1))
        bad=result['groups']['steady']
        self.assertEqual(bad['gaps'],{fb.SUSPECT:1})
        self.assertEqual(bad['suspect_price_paths'],1)
        self.assertIsNone(bad['mean_return_pct'])
        self.assertIsNone(bad['non_overlapping_net_scenarios_pct']['50'])
        self.assertIsNone(bad['worst_drawdown_pct'])
        self.assertEqual(result['groups']['reference']['mean_return_pct'],4)

    def test_control_price_jump_does_not_suppress_valid_signal_return(self):
        self.put(0,[row('A'),row('B'),row('C')],picks='A')
        self.put(1,[row('A'),row('B'),row('C')])
        self.put(2,[row('A',110),row('B',103),row('C',200)])
        g=fb.evaluate(self.base,'CN',1)['groups']['steady']
        self.assertEqual(g['mean_return_pct'],10)
        self.assertEqual(g['reference_excess_pp'],7)
        self.assertIsNone(g['matched_control_excess_pp'])
        self.assertEqual(g['control_suspect_price_paths'],1)

    def test_incremental_control_quote_tracking_and_future_exclusion(self):
        self.put(0,[row('A'),row('B'),row('C')],picks='A')
        self.put(1,[row('A'),row('B')])
        self.put(2,[row('A'),row('B'),row('C',110)])
        d=self.days[1]
        with patch.object(fb,'fetch_quotes',return_value={}) as fetch:
            stats = fb.refresh_metrics(self.base,'CN',d,now=datetime.combine(d,time(17),fb.BJT))
            fetch.assert_called_once_with(['C'],'CN',timeout=2)
        self.assertEqual(stats['tracking']['gaps'],{'quote_missing':1})
        self.assertEqual(stats['research_results'][0]['stored'],2)
        g=fb.evaluate(self.base,'CN',1)['groups']['steady']
        self.assertEqual(g['complete'],1)
        self.assertIsNone(g['matched_control_excess_pp'])
        self.fetch.assert_not_called()
