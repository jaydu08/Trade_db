"""Frozen signal books, real exchange clocks and offline quote fixtures."""
import gzip
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import call, patch

from modules.monitor import forward_book as fb


class ForwardRetry(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        mock = patch.object(fb, 'fetch_quotes', return_value={})
        self.fetch = mock.start()
        self.addCleanup(mock.stop)
        self.end = date(2026, 12, 15)
        self.start = fb._close('CN', self.end) + timedelta(minutes=18)
        self.summary = self.root/'CN.evaluation.json'

    def put(self, day, prices, picks='', reference='', market='CN'):
        rows = [dict(symbol=s, prices=[p], volume=[20], sector='工业', cap=100, amount=1000)
                for s,p in prices.items()]
        data = dict(market=market, session_date=str(day), rows=rows, legacy=list(reference))
        generated = fb._close(market, day) + timedelta(minutes=8)
        fb.freeze(self.root, data, dict(generated_at=generated.isoformat()),
                  [dict(symbol=s,profile='steady') for s in picks])
        return self.root/'research'/market/f'{day}.{fb.VERSION}.json.gz'

    def quote(self, symbol, price=100, **kw):
        q = dict(symbol=symbol, price=price, volume=30, timestamp=f'{self.end} 15:01:00',
                 timestamp_timezone='Asia/Shanghai', session_scope='regular', adjustment='unadjusted')
        return {**q, **kw}

    def setup_books(self, picks='AB', reference='C'):
        origin = self.put(self.end-timedelta(days=1),dict.fromkeys(picks+reference,100),picks,reference)
        today = self.put(self.end,{'A':100})
        return origin, today, today.parent/'outcomes'/today.name

    def refresh(self, minutes=0):
        return fb.refresh_metrics(self.root,'CN',self.end,now=self.start+timedelta(minutes=minutes))

    def test_retry_only_initial_gaps_and_keep_frozen_prices(self):
        origin, today, outcome = self.setup_books('AB', 'CDE')
        original = [p.read_bytes() for p in (origin,today)]
        self.fetch.return_value = {'B':self.quote('B',106), 'D':self.quote('D',suspended=True),
                                   'E':self.quote('E',volume=0)}
        first = self.refresh()
        self.assertEqual(first['tracking']['gaps'],{'quote_missing':1,'zero_volume':1,'suspended':1})
        self.assertEqual(self.refresh(14),first)
        self.fetch.return_value = {s:self.quote(s,111) for s in 'ABCDE'}
        second = self.refresh(15)
        self.assertEqual(self.refresh(60),second)
        self.assertEqual(self.fetch.call_args_list,[
            call(list('BCDE'),'CN',timeout=2),call(['C'],'CN',timeout=2)])
        record = fb._read(outcome)
        self.assertEqual(record['prices'],{'A':100,'B':106,'C':111})
        self.assertEqual(record['gaps'],{'D':'suspended','E':'zero_volume'})
        self.assertEqual(record['tracking']['attempts'],2)
        self.assertEqual(record['tracking']['requested'],4)
        self.assertEqual(record['tracking']['last_requested'],1)
        self.assertEqual(record['tracking']['recovered'],2)
        self.assertEqual(set(record['tracking']['extra_timestamps']),{'B','C'})
        self.assertEqual([p.read_bytes() for p in (origin,today)],original)

    def test_persistent_timeouts_and_lost_summary_still_respect_limits(self):
        _, _, outcome = self.setup_books()
        self.fetch.side_effect = TimeoutError()
        with self.assertLogs(fb.LOG,level='WARNING'):
            for minute in (0, 1, 14, 15, 16, 30, 60, 90):
                if self.summary.exists():
                    self.summary.unlink()
                self.refresh(minute)
        self.assertEqual(self.fetch.call_count,3)
        self.assertEqual(fb._read(outcome)['tracking']['attempts'],3)
        self.assertEqual(fb._read(outcome)['gaps'],{'B':'quote_missing','C':'quote_missing'})

    def test_capped_or_invalid_identity_never_expand_retry_set(self):
        _, _, outcome = self.setup_books('ABC','DE')
        self.fetch.return_value = {'B':self.quote('B'), 'C':self.quote('X')}
        with patch.object(fb,'MAX_EXTRA',3):
            self.refresh()
            self.fetch.return_value = {'D':self.quote('D')}
            self.refresh(15)
        self.assertEqual(self.fetch.call_args_list,[
            call(list('BCD'),'CN',timeout=2),call(['D'],'CN',timeout=2)])
        self.assertEqual(fb._read(outcome)['gaps'],
                         {'C':'identity_or_session_mismatch','E':'request_cap'})

    def test_wrong_day_intraday_and_future_ticks_never_become_outcomes(self):
        _, _, outcome = self.setup_books('AB','CD')
        self.fetch.return_value = dict(B=self.quote('B',timestamp='2026-12-14 15:00:01'),
                                       C=self.quote('C',timestamp='2026-12-15 14:59:59'),
                                       D=self.quote('D',timestamp='2026-12-15 15:45:00'))
        self.assertEqual(self.refresh()['tracking']['gaps'],{'not_session_close':3})
        self.assertEqual(self.refresh(15)['tracking']['gaps'],{'not_session_close':3})
        self.assertEqual(fb._read(outcome)['prices'],{'A':100})
        self.fetch.return_value = {s:self.quote(s) for s in 'BCD'}
        self.assertEqual(self.refresh(30)['tracking']['gaps'],{})
        self.assertEqual(self.fetch.call_count,3)

    def test_no_historical_repair_or_lookahead(self):
        _, _, outcome = self.setup_books()
        self.assertIsNone(self.refresh(-19))  # before close
        self.assertIsNone(self.refresh(-12))  # before publication
        self.assertIsNone(fb.refresh_metrics(self.root,'CN',self.end,now=self.start.replace(tzinfo=None)))
        self.fetch.assert_not_called()
        self.refresh()
        before = outcome.read_bytes()
        self.assertIsNone(self.refresh(-1))  # cache is from the future
        self.summary.unlink()
        self.assertIsNone(self.refresh(-1))  # outcome sidecar is from the future
        self.refresh(300)  # more than 5 hours after close
        self.summary.unlink()
        self.refresh(24*60)
        self.assertEqual(self.fetch.call_count,1)
        self.assertEqual(outcome.read_bytes(),before)
        tomorrow = self.end+timedelta(days=1)
        self.put(tomorrow,dict.fromkeys('ABC',100))
        fb.refresh_metrics(self.root,'CN',tomorrow,now=self.start+timedelta(days=1))
        current = self.summary.read_bytes()
        self.assertIsNone(self.refresh(24*60+60))
        self.assertEqual(self.summary.read_bytes(),current)

    def test_legacy_sidecar_can_retry_within_the_same_window(self):
        _, _, outcome = self.setup_books()
        self.refresh()
        doc = fb._read(outcome)
        del doc['tracking']['attempts'], doc['tracking']['last_requested']
        with gzip.open(outcome,'wt') as f:
            json.dump(doc,f)
        self.summary.unlink()
        self.refresh(10)
        self.assertEqual(self.fetch.call_count,1)
        self.fetch.return_value = {s:self.quote(s) for s in 'BC'}
        self.assertEqual(self.refresh(60)['tracking']['attempts'],2)
        self.assertEqual(self.fetch.call_count,2)

    def test_us_early_close_uses_exchange_date_across_beijing_midnight(self):
        end = date(2026,12,24)
        self.put(date(2026,12,23),{'A':100,'B':100},'A','B',market='US')
        self.put(end,{'A':110},market='US')
        now = datetime.fromisoformat('2026-12-25T02:18:00+08:00')
        fb.refresh_metrics(self.root,'US',end,now=now)
        self.fetch.return_value = {'B':self.quote('B',timestamp='2026-12-24 13:01:00',
                                                  timestamp_timezone='America/New_York')}
        stats = fb.refresh_metrics(self.root,'US',end,now=now+timedelta(hours=3))
        self.assertEqual(stats['tracking']['recovered'],1)
        self.assertEqual(self.fetch.call_count,2)

    def test_control_exit_retry_updates_only_matched_benchmark(self):
        self.put(date(2026,12,7),dict.fromkeys('ABC',100),'A','B')
        for d in (8,9,10,11,14):
            self.put(date(2026,12,d),dict.fromkeys('ABC',100))
        self.put(self.end,{'A':110,'B':101})
        g = self.refresh()['research_results'][0]['groups']['steady']
        self.assertEqual((g['gaps'],g['control_gaps'],g['control_priced']),({}, {'exit:quote_missing':1},0))
        self.assertEqual(g['mean_return_pct'],10)
        self.assertIsNone(g['matched_control_excess_pp'])
        self.fetch.return_value = {'C':self.quote('C',102)}
        g = self.refresh(15)['research_results'][0]['groups']['steady']
        self.assertEqual((g['gaps'],g['control_gaps'],g['control_priced']),({}, {},1))
        self.assertEqual(g['mean_return_pct'],10)
        self.assertEqual(g['matched_control_excess_pp'],8)
        self.assertEqual(fb.evaluate(self.root,'CN',5)['groups']['steady'],g)
        self.assertEqual(self.fetch.call_count,2)
