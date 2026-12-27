import datetime as dt
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from modules.ingestion import session_amounts as evidence
from modules.monitor import trend_service as trend
from modules.monitor.trend_service import TrendService

DAY = dt.date(2026, 12, 24)


class PoolAmounts(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        root = patch.object(trend, '_ROOT', self.root)
        root.start()
        self.addCleanup(root.stop)

    def store(self, market, rows, day=DAY):
        return evidence.store(self.root, market, day, rows, evidence.PRIMARY[market], full=False)

    def test_direct_amount_requires_confirmed_field_and_unit(self):
        base = dict(provider='Tencent', currency='HKD', amount_basis='provider_reported',
                    amount=825410, volume=10000)
        amount = TrendService._pool_quote_amount
        self.assertEqual(amount('HK', base), 825410)
        self.assertEqual(amount('CN', dict(base, currency='CNY')), 825410)
        for changes in (dict(provider='Sina'), dict(currency='USD'), dict(amount_unit='shares'),
                        dict(amount_basis='volume_times_price'), dict(amount_quality='unverified'),
                        dict(amount=0), dict(amount=float('nan')), dict(amount=None)):
            self.assertEqual(amount('HK', dict(base, **changes)), 0)

    def test_local_join_only_on_matching_session_security_and_price(self):
        self.store('HK', {'00700':(70,700001), '01024':(23,230001), '09988':(90,900001)})
        self.store('HK', {'03690':(81,810001)}, DAY - dt.timedelta(days=1))
        self.store('CN', {'000700':(70,700002)})
        items = [dict(symbol='700',price=70,name='A',amount=0),
                 dict(symbol='01024',price=23.1,amount=0),
                 dict(symbol='09988',price=90,amount=890001),
                 dict(symbol='03690',price=81,amount=0),
                 dict(symbol='000700',price=70,amount=0)]
        expected = [dict(item) for item in items]
        expected[0]['amount'] = 700001
        with patch.object(evidence, 'lookup', wraps=evidence.lookup) as reader:
            TrendService._fill_pool_amounts('HK', DAY, items)
            reader.assert_called_once_with(self.root, 'HK', [DAY], {'00700','01024','03690'})
        self.assertEqual(items, expected)
        TrendService._fill_pool_amounts('CN', DAY, items)
        self.assertEqual(items[-1]['amount'], 700002)

    def test_read_error_does_not_block_price_or_touch_other_markets(self):
        items = [dict(symbol='600001', price=8, amount=0)]
        with patch.object(evidence, 'lookup', side_effect=OSError) as lookup:
            TrendService._fill_pool_amounts('US', DAY, items)
            lookup.assert_not_called()
            with self.assertLogs(trend.logger, level='WARNING'):
                TrendService._fill_pool_amounts('CN', DAY, items)
        self.assertEqual(items, [dict(symbol='600001', price=8, amount=0)])

    def test_eod_batch_keeps_provider_close_and_source(self):
        self.store('HK', {'00700':(359,3621857086), '01024':(23.2,1279628031)})
        seeds = [SimpleNamespace(market='HK', symbol=s, name=s) for s in ['00700','01024','09988']]
        quotes = {
            '00700':dict(provider='Sina', timestamp='2026/12/24 12:12:00', price=359,
                         amount=10113183,volume=10113183,pct_chg=-0.4,turnover_rate=0.3),
            '01024':dict(provider='Sina', timestamp='2026/12/23 16:13:00', price=23.2),
            '09988':dict(provider='Sina', timestamp='2026/12/24 12:11:00', price=80,volume=1000),
        }
        with patch.object(trend, 'dt', wraps=dt) as clock, \
                patch.object(trend, 'get_ledger_session') as session, \
                patch.object(TrendService, '_pick_trusted_quote', side_effect=lambda s,m:quotes[s]), \
                patch.object(TrendService, 'save_daily_bars', return_value=2) as save:
            clock.date.today.return_value = DAY
            session.return_value.__enter__.return_value.exec.return_value.all.return_value = seeds
            report = TrendService.refresh_pool_daily_bars(['HK'], backfill_history=False)
        self.assertEqual(report['HK']['quoted'], 2)
        save.assert_called_once()
        self.assertEqual(save.call_args.kwargs, dict(source='trend_pool_refresh_eod', us_quotes=None))
        rows = {r['symbol']:r for r in save.call_args.args[1]}
        self.assertEqual(rows['00700'], dict(symbol='00700',name='00700',price=359,pct_chg=-0.4,
                                           turnover_rate=0.3,amount=3621857086))
        self.assertEqual(rows['09988']['amount'], 0)
        self.assertNotIn('01024',rows)
