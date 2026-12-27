import gzip
import json
import unittest
from datetime import date, datetime, time
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from modules.monitor import forward_book as fb
from scripts.evaluate_slow_trend import summary

FIRST = date(2026, 12, 14)


def at(d):
    return datetime.combine(d, time(17), fb.BJT)


def quote(s, d, p=100, **overrides):
    q = dict(symbol=s, price=p, volume=100, timestamp=f'{d} 15:01:00',
             timestamp_timezone='Asia/Shanghai', session_scope='regular', adjustment='unadjusted')
    return {**q, **overrides}


class ForwardResearch(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.dates = [FIRST]
        for _ in range(61):
            self.dates.append(fb.next_session('CN', self.dates[-1]))
        self.mock = patch.object(fb, 'fetch_quotes', return_value={})
        self.fetch = self.mock.start()
        self.addCleanup(self.mock.stop)

    def put(self, i, prices, signal=False, other=None):
        day = self.dates[i]
        data = dict(market='CN', session_date=str(day), rows=[
            dict(symbol=s, prices=[p], volume=[100], unused='SECRET') for s,p in prices.items()
        ], unused='SECRET', sector_map={'A':'能源'}, classifications={}, tracking={'prior_sessions':[]})
        picks = []
        if signal:
            data.update(legacy=['B'], legacy_groups={'steady':['B'],'swing':[]},
                        signals=[dict(symbol='C', tags=['趋势回调','独立走弱'], residual_z=-2.3)])
            picks = [dict(symbol='A', profile='steady', legacy_rank=None, extra='SECRET'),
                     dict(symbol='D', profile='jump', legacy_rank=None),
                     dict(symbol='E', profile='swing', legacy_rank=None)]
        if other:
            data.update(other)
        fb.freeze(self.root, data, dict(generated_at=at(day).isoformat()), picks)

    def update(self, i):
        d = self.dates[i]
        return fb.refresh_metrics(self.root, 'CN', d, now=at(d))

    def test_immutable_permitted_fields_and_offline_summary(self):
        self.put(0, {'A':100}, signal=True)
        self.put(0, {'A':200})
        with gzip.open(next(self.root.rglob('*.gz')), 'rt') as f:
            record = json.load(f)
        self.assertNotIn('SECRET', json.dumps(record))
        self.assertIsNone(record['candidates'][0]['legacy_rank'])
        self.assertEqual(record['data']['signals'][0]['residual_z'], -2.3)
        self.assertEqual(record['data']['rows'][0]['prices'], [100])
        self.assertIn('sector_map', record['data'])
        self.assertIn('classifications', record['data'])
        self.assertIn('tracking', record['data'])
        self.assertEqual(record['data']['legacy_groups']['steady'], ['B'])
        self.assertEqual([r['horizon'] for r in summary(self.root)['markets']['CN']], [5,20,60])
        self.fetch.assert_not_called()

    def test_dropped_legacy_and_tagged_symbols_independent_tracking(self):
        self.put(0, dict.fromkeys('ABCDE',100), signal=True)
        self.update(0)
        for i in range(1, 7):
            # None of B (legacy only), C (tag only) or E (swing) remains in the daily panel.
            self.put(i, {'A':[100,100,120,90,105,100,110][i], 'D':100})
            self.fetch.return_value = {
                s: quote(s, self.dates[i], p if i == 6 else 100)
                for s,p in (('B',105), ('C',80), ('E',120))}
            result = self.update(i)
            self.fetch.assert_called_with(['B','C','E'], 'CN', timeout=2)
        self.assertEqual(self.fetch.call_count, 6)
        self.assertEqual(self.update(6), result)
        self.assertEqual(self.fetch.call_count, 6)
        self.assertEqual(result['tracking']['recovered'], 3)
        row = result['research_results'][0]
        self.assertEqual(row['complete'], 1)
        self.assertEqual(row['mean_return_pct'], {'steady':10, 'reference':5, 'same_pool':10})
        g = row['groups']
        self.assertEqual(g['steady']['reference_excess_pp'], 5)
        self.assertEqual(g['steady']['net_scenarios_pct']['20'], 9.8)
        self.assertEqual(g['steady']['worst_mae_pct'], -10)
        self.assertEqual(g['steady']['worst_drawdown_pct'], -25)
        self.assertEqual(g['tag:独立走弱']['mean_return_pct'], -20)
        self.assertEqual(g['tag:趋势回调']['same_pool_excess_pp'], -30)
        self.assertEqual(g['jump']['mean_return_pct'], 0)
        self.assertEqual(g['swing']['mean_return_pct'], 20)
        self.assertEqual(summary(self.root, [75])['markets']['CN'][0]['groups']['steady']
                         ['net_scenarios_pct']['75'], 9.25)
        self.assertEqual(self.fetch.call_count, 6)

    def test_gaps_no_reweighting_or_imputed_path(self):
        self.put(0, dict.fromkeys('ABCDE',100), signal=True)
        self.put(1, dict.fromkeys('ABCDE',100))
        self.put(6, {'A':111, 'C':96})
        self.fetch.return_value = {'B':quote('B', self.dates[6], volume=0),
                                   'E':quote('E', self.dates[6], suspended=True)}
        r = self.update(6)['research_results'][0]
        self.assertEqual((r['complete'], r['incomplete']), (0,1))
        self.assertIsNone(r['mean_return_pct']['steady'])
        self.assertEqual(r['groups']['steady']['mean_return_pct'], 11)
        self.assertIsNone(r['groups']['steady']['worst_mae_pct'])
        self.assertIsNone(r['groups']['steady']['same_pool_excess_pp'])
        self.assertEqual(r['groups']['reference']['gaps'], {'exit:zero_volume':1})
        self.assertEqual(r['groups']['swing']['gaps'], {'exit:suspended':1})
        self.assertEqual(r['groups']['jump']['gaps'], {'exit:quote_missing':1})
        self.assertEqual(r['groups']['tag:独立走弱']['mean_return_pct'], -4)

    def test_price_acceptance_sessions(self):
        d = date(2026,12,24)
        for m,tz,h in [('CN','Asia/Shanghai',15), ('HK','Asia/Hong_Kong',12), ('US','America/New_York',13)]:
            def reason(stamp, **kwargs):
                q = quote('A', d, timestamp=stamp, timestamp_timezone=tz, **kwargs)
                return fb._quote_reason(q, 'A', m, d, datetime.fromisoformat('2026-12-25T03:00:00+08:00'))
            self.assertIsNone(reason(f'{d} {h}:11:00'))
            self.assertEqual(reason(f'{d} {h-1}:59:00'), 'not_session_close')
            self.assertEqual(reason(f'2026-12-23 {h}:11:00'), 'not_session_close')
            self.assertEqual(reason(f'{d} {h}:11:00', adjustment='qfq'), 'price_unverified')
            self.assertEqual(reason(f'{d} {h}:11:00', session_scope='pre'), 'identity_or_session_mismatch')
        self.assertEqual(reason(f'{d} 14:01:00'), 'not_session_close')

    def test_tracking_budget_error_isolated_and_no_lookahead(self):
        self.put(0, {}, other={'signals':[dict(symbol=str(i),tags=['test']) for i in range(310)]})
        self.put(1, {})
        self.put(6, {'C':100})
        self.fetch.side_effect = TimeoutError('test')
        with self.assertLogs(fb.LOG, level='WARNING'):
            r = self.update(1)
        self.assertEqual(len(self.fetch.call_args.args[0]), fb.MAX_EXTRA)
        self.assertEqual(r['tracking']['gaps'], {'request_cap':10,'quote_missing':300})
        self.assertEqual(r['research_results'][0]['stored'], 2)
        self.assertEqual(r['research_results'][0]['complete'], 0)
        self.assertEqual(self.fetch.call_count, 1)

    def test_60_sessions_with_gaps_not_60_published_files(self):
        self.put(0, dict.fromkeys('ABCDE',100), signal=True)
        self.put(1, dict.fromkeys('ABCDE',100))
        self.put(61, dict.fromkeys('ABCDE',120))
        r = fb.evaluate(self.root, 'CN', 60)
        self.assertEqual((r['complete'], r['pending']), (1,2))
        self.assertEqual(r['groups']['steady']['mean_return_pct'], 20)
        self.assertEqual(r['groups']['steady']['complete_paths'], 0)
        self.assertIsNone(r['groups']['steady']['worst_drawdown_pct'])
        self.fetch.assert_not_called()

    def test_tag_only_session_and_expiry(self):
        self.put(0, {'A':100}, other={'signals':[dict(symbol='A', tags=['独立走强'])], 'legacy':[]})
        self.put(1, {'A':120})
        self.put(6, {'A':105})
        self.put(61, {})
        self.fetch.return_value = {'A':quote('A', self.dates[61], 126)}
        result = self.update(61)
        row = result['research_results'][0]
        self.assertEqual((row['complete'], row['incomplete'], row['no_pair']), (0,0,3))
        self.assertEqual(row['groups']['tag:独立走强']['mean_return_pct'], -12.5)
        long = result['research_results'][-1]['groups']['tag:独立走强']
        self.assertEqual(long['mean_return_pct'], 5)
        self.assertIsNone(long['reference_excess_pp'])
        self.dates.append(fb.next_session('CN', self.dates[-1]))
        self.put(62, {})
        self.assertEqual(self.update(62)['tracking']['pending'], 0)
        self.assertEqual(self.fetch.call_count, 1)
