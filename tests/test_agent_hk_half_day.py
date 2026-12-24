import sys
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from agent_market_calendar import market_phase
from agent_market_scan import validate_quote
from modules.ingestion.market_context import fetch_indices


class HalfDay(unittest.TestCase):
    def check(self, day='2026-12-24', tick='11:59:59', at='19:12:00', market='HK'):
        checked = datetime.fromisoformat(f'{day}T{at}+08:00')
        quote = dict(price=10, pct_chg=1, timestamp=f'{day} {tick}')
        return validate_quote(market, checked.date(), quote, checked, '00700')

    @patch('modules.ingestion.tencent_quote.fetch_unadjusted_daily')
    def test_boundary_keeps_raw_time(self, daily):
        for day in ('2026-02-16', '2026-12-24', '2026-12-31'):
            date = datetime.fromisoformat(day).date()
            daily.return_value = [(date, 10)]
            parsed, error = self.check(day)
            self.assertIsNone(error)
            self.assertEqual(parsed[2].isoformat(), day+'T11:59:59+08:00')
            self.assertEqual(market_phase('HK', datetime.fromisoformat(day+'T12:10:00+08:00')), 'post_close')

    @patch('modules.ingestion.tencent_quote.fetch_unadjusted_daily')
    def test_no_relaxation(self, daily):
        self.assertEqual(self.check('2026-12-23')[1], 'pre_close_quote')
        self.assertEqual(self.check(market='CN')[1], 'pre_close_quote')
        self.assertIsNone(self.check(tick='11:59:58')[0])
        self.assertIsNone(self.check(at='12:09:59')[0])
        daily.assert_not_called()

    @patch('modules.ingestion.tencent_quote.fetch_unadjusted_daily')
    def test_bad_close(self, daily):
        for day, price in [('2026-12-23',10), ('2026-12-24',11)]:
            daily.return_value = [(datetime.fromisoformat(day).date(), price)]
            self.assertIsNone(self.check()[0])
        daily.side_effect = TimeoutError()
        self.assertIsNone(self.check()[0])

    @patch('modules.ingestion.tencent_quote.fetch_quotes')
    @patch('modules.ingestion.tencent_quote.fetch_unadjusted_daily')
    def test_index(self, daily, quotes):
        now = datetime.fromisoformat('2026-12-24T19:12:00+08:00')
        daily.return_value = [(now.date(), 10)]
        quotes.return_value = {'HSTECH':dict(timestamp='2026-12-24 11:59:59',price=10,pct_chg=1)}
        rows = fetch_indices('HK', '2026-12-24', now)
        self.assertEqual([r['close'] for r in rows], [None, None, 10])
        self.assertEqual(rows[-1]['turnover_quality'], 'unverified')
        self.assertIsNone(rows[-1]['turnover_currency'])
