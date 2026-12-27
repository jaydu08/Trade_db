"""Offline fixtures for the optional, isolated BaoStock worker."""
from datetime import date
import importlib.util
import io
import json
import os
from pathlib import Path
from subprocess import TimeoutExpired
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

# Load just this file so the worker tests do not require any ingestion SDKs.
spec = importlib.util.spec_from_file_location('cn_turnover', Path(__file__).resolve().parents[1]
                                             / 'modules/ingestion/cn_turnover.py')
cn = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cn)
DAY = date(2026, 12, 25)
PREV = date(2026, 12, 24)
FIELDS = 'volume,code,amount,date,close,high,low,adjustflag,tradestatus'.split(',')


def quote(**overrides):
    vals = dict(zip(FIELDS, ('10000', 'sh.600000', '105460.30', str(DAY), '10.60', '10.9', '10.3', '3', '1')))
    vals.update(overrides)
    return [vals[k] for k in FIELDS]


class TestTurnover(unittest.TestCase):
    def test_equity_markets_and_correct_units(self):
        rows = [quote(code=k) for k in ('sh.600000','sz.000001','sz.300001','sh.688123','bj.920001',
                                        'sh.000001','sz.399001','sh.510300','sz.200001','sz.600000')]
        parsed = cn._parse(DAY, FIELDS, rows)
        self.assertEqual(parsed, {s:(10.60,105460.30) for s in ('600000','000001','300001','688123','920001')})

    def test_inconsistent_rows_skipped(self):
        rows = [quote(date=str(PREV)), quote(adjustflag='2'), quote(tradestatus='0'),
                quote(close='nan'), quote(amount='inf'), quote(volume='0'), quote(amount='0'),
                quote(volume='100'), quote(amount='10.54603'), quote(close='11.0'), quote()[:-1]]
        self.assertEqual(cn._parse(DAY, FIELDS, rows), {})
        self.assertEqual(cn._parse(DAY, FIELDS[:-1], [quote()[:-1]]), {})
        self.assertEqual(cn._parse(DAY, FIELDS+['date'], [quote()+[str(DAY)]]), {})

    def test_conflict_is_not_last_write_wins(self):
        rows = [quote(), quote(amount='105470.3'), quote(), quote(code='sz.000001')]
        self.assertEqual(cn._parse(DAY, FIELDS, rows), {'000001':(10.6,105460.3)})

    def test_permission_error_and_session_lifecycle(self):
        bs, out = Mock(), io.StringIO()
        bs.login.return_value.error_code = '0'
        bs.query_daily_history_k_AStock.return_value.error_code = '403'
        with self.assertLogs(cn.LOG):
            cn._query(bs, [DAY, PREV], out)
        self.assertEqual(out.getvalue(), '')
        bs.login.assert_called_once_with()
        bs.query_daily_history_k_AStock.assert_called_once_with(date=str(DAY))
        bs.logout.assert_called_once_with()

    def test_timeout_preserves_finished_dates_and_discards_partial(self):
        line = json.dumps([str(DAY), {'600000':[10.60,105460.3]}]).encode()
        raw = line + b'\n' + line[:20]
        with patch.object(cn.subprocess, 'run', side_effect=TimeoutExpired('x', 1, output=raw)), self.assertLogs(cn.LOG):
            self.assertEqual(cn.fetch_many([DAY, PREV], timeout=1), {DAY:{'600000':(10.60,105460.3)}})

    def test_unavailable_and_noop(self):
        with patch.object(cn.subprocess, 'run', side_effect=OSError) as run:
            self.assertEqual(cn.fetch_many([]), {})
            run.assert_not_called()
            with self.assertLogs(cn.LOG):
                self.assertEqual(cn.fetch(DAY), {})

    def test_isolated_sdk_queries_distinct_dates_once(self):
        fake = """
from types import SimpleNamespace
calls = set()
def login():
    print('sdk connected')
    return SimpleNamespace(error_code='0')
def logout():
    print('sdk disconnected')
def query_daily_history_k_AStock(date):
    assert date not in calls
    calls.add(date)
    row = %r
    row[3] = date
    return SimpleNamespace(error_code='0', fields=%r, data=[row])
""" % (quote(), FIELDS)
        with TemporaryDirectory() as directory, patch.dict(os.environ, {'PYTHONPATH':directory}):
            sdk = Path(directory)/'baostock.py'
            sdk.write_text(fake)
            self.assertEqual(cn.fetch_many([DAY, DAY, PREV]), {d:{'600000':(10.60,105460.30)} for d in (DAY,PREV)})
            sdk.write_text('raise ImportError()')
            self.assertEqual(cn.fetch(DAY), {})


if __name__ == '__main__':
    unittest.main()
