"""Offline regression tests for adjusted background. No network or built-in current date."""
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from modules.monitor import long_context as lc


NOW = datetime(2026, 12, 26, 9, tzinfo=timezone.utc)
CASES = {
    'CN': ('601100', 'sh601100', date(2026, 12, 25), date(2025, 12, 15)),
    'HK': ('00700', 'hk00700', date(2026, 12, 24), date(2025, 12, 18)),
    'US': ('AAPL', 'usAAPL.OQ', date(2026, 12, 24), date(2025, 12, 26))
}


def sample(m):
    s, code, end, _ = CASES[m]
    bars = [[str(day), '100', '100', '101', '99', '250'] for day in lc._days(m, end)]
    k = 'qfqday' if m == 'CN' else 'day'
    body = {'data': {code: {'qt': {code:['', '', code[2:]]}, k:bars}}}
    p = {'market':m, 'session_date':str(end), 'rows':[{'symbol':s,'prices':[100.]*60}]}
    key = 'AAPL_qfq' if m == 'US' else 'hk00700qfq'
    factors = [{'d':str(end), 'f':'1'}, {'d':'1900-01-01', 'f':'0.95'}]
    if m == 'US':
        factors[0]['c'] = '0'
        factors[1]['c'] = '-5'
    raw = 'var '+key+'= '+json.dumps({'total':2,'data':factors})+'; /* ignored signature */'
    return s, code, end, p, body, bars, raw


class LongContext(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        clock = patch.object(lc, 'datetime', wraps=datetime)
        clock.start().now.return_value = NOW
        self.addCleanup(clock.stop)
        self.sleep = patch.object(lc.time, 'sleep')
        self.sleep.start()
        self.addCleanup(self.sleep.stop)

    def test_holidays_and_baselines(self):
        for m, (_, _, end, start) in CASES.items():
            ds = lc._days(m, end)
            self.assertEqual((len(ds),ds[0],ds[-1]), (251,start,end))
            self.assertEqual(ds[-121], date(2026,7,2 if m=='CN' else 7))
        self.assertEqual(lc._days('HK',date(2026,12,25)), ())
        self.assertNotIn(date(2025,12,26),lc._days('HK', CASES['HK'][2]))

    @patch.object(lc.requests, 'get')
    def test_collector_identity_adjustment_and_local_replay(self, get):
        for m in CASES:
            s, _, end, data, body, bars, raw = sample(m)
            response = Mock(status_code=200, content=b'v_usAAPL="200~Apple~AAPL.OQ~100";', text=raw)
            response.json.return_value = body
            get.return_value = response
            bars[0][2] = '99'
            self.assertEqual(lc.refresh(self.root,data,end,[s,s])['ok'], 1)
            get.reset_mock()
            self.assertEqual(lc.refresh(self.root,data,end,[s]), {'requested':0})
            info = lc.context(self.root,data,end)[s]
            self.assertEqual(info['source'], lc.SOURCES[m])
            self.assertEqual(info['return_120s_pct'], {'CN':0,'HK':5.26,'US':11.11}[m])
            self.assertAlmostEqual(info['return_250s_pct'], round(100*(100/{
                'CN':99,'HK':99*.95,'US':99*.95-5}[m]-1),2))
            self.assertEqual(info['quality'],'ok')
            self.assertIsNone(info['missing_reason'])
            earlier = lc.context(self.root,data,end,cutoff=NOW-timedelta(seconds=1))[s]
            self.assertEqual(earlier['missing_reason'], 'observation_cutoff')
            data['rows'][0]['prices'][-1] = 102.
            self.assertEqual(lc.context(self.root,data,end)[s]['missing_reason'], 'end_close_conflict')
            get.assert_not_called()

    def test_partial_windows_do_not_jump_over_missing_session(self):
        s,code,end,data,body,bars,raw = sample('HK')
        bars[5][5] = '0'
        points = lc._series('HK',s,code,body,raw,end,[100.]*60)
        entry = dict(points=points,start=bars[0][0],checked_at=NOW.isoformat())
        def describe():
            return lc._describe('HK',data['rows'][0],end,entry,NOW)
        result = describe()
        self.assertEqual(result['quality'], 'partial')
        self.assertIsNone(result['return_250s_pct'])
        self.assertIsNone(result['high_gap_250s_pct'])
        self.assertEqual(result['return_120s_pct'], 5.26)
        points[-120] = None
        self.assertIsNone(describe()['return_120s_pct'])
        self.assertEqual(describe()['missing_reason'], 'incomplete_120s')

    def test_wrong_ticker_future_factor_overlap_and_unsupported_raw(self):
        s,code,end,_,body,bars,raw = sample('US')
        def read(script, prices=None):
            return lc._series('US',s,code,body,script,end,prices or [100.]*60)
        for altered in (raw.replace(s,'META'),raw.replace(str(end),'2027-01-01'),
                        raw.replace('1900-01-01',str(end)),raw.replace('"total": 2','"total": 4')):
            with self.assertRaises(lc.Invalid):
                read(altered)
        with self.assertRaisesRegex(lc.Invalid,'overlap_conflict'):
            read(raw,[101.]+[100.]*59)
        bars[-2][0] = str(end)
        with self.assertRaisesRegex(lc.Invalid,'duplicate_or_foreign_session'):
            read(raw)
        s,code,end,_,body,bars,raw = sample('CN')
        instrument = body['data'][code]
        instrument['day'] = instrument.pop('qfqday')
        with self.assertRaisesRegex(lc.Invalid,'no_qfqday'):
            lc._series('CN',s,code,body,raw,end,[100.]*60)

    def test_jump_blocks_only_affected_window(self):
        s,code,end,data,body,bars,raw = sample('CN')
        points = lc._series('CN',s,code,body,raw,end,[100.]*60)
        points[20][1] = 500
        info = lc._describe('CN', data['rows'][0], end,
                            dict(points=points,start=bars[0][0],checked_at=NOW.isoformat()), NOW)
        self.assertEqual(info['risk_flags'], ['复权跳变待核'])
        self.assertEqual(info['return_120s_pct'],0)
        self.assertIsNone(info['return_250s_pct'])

    @patch.object(lc.requests, 'get')
    def test_no_backfill_and_stop_on_limits(self, get):
        s,_,end,data,*_ = sample('CN')
        data['rows'].append({'symbol':'600000','prices':[11.]*60})
        self.assertEqual(lc.refresh(self.root,data,end,[s],budget=0), {'requested':0})
        self.assertEqual(lc.refresh(self.root,data,end-timedelta(days=1),[s]), {'wrong_session':1})
        get.assert_not_called()
        get.return_value = Mock(status_code=429)
        self.assertEqual(lc.refresh(self.root,data,end,[s,'600000'])['rate_stop'],1)
        self.assertEqual(get.call_count,1)
        self.assertEqual(lc.context(self.root,data,end)[s]['quality'], 'missing')
