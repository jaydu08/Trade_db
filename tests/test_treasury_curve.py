from datetime import date, datetime
from unittest import TestCase
from unittest.mock import patch

from modules.ingestion.treasury_curve import fetch_treasury, parse_curve, windows

NOW = datetime.fromisoformat('2026-12-27T12:00:00+08:00')


class XML:
    url='https://home.treasury.gov/'

    def __init__(self,url,params,**kwargs):
        self.month=params['field_tdr_date_value_month']
        self.real='real' in params['data']

    def __enter__(self):
        return self

    def __exit__(self,*args):
        return False

    def raise_for_status(self):
        pass

    def iter_content(self, size):
        days = ['2026-12-17','2026-12-23','2026-12-24'] if self.month=='202612' else ['2026-11-24']
        yield b'<root>'
        for n,day in enumerate(days):
            fields=f'<TC_10YEAR>{2+n/100}</TC_10YEAR>' if self.real else f'<BC_2YEAR>4</BC_2YEAR><BC_10YEAR>{5+n/100}</BC_10YEAR>'
            yield f'<properties><NEW_DATE>{day}T00:00:00</NEW_DATE>{fields}</properties>'.encode()
        yield b'</root>'


class TestCurves(TestCase):
    def test_yield_not_price(self):
        rows=fetch_treasury(NOW,[],XML)
        self.assertEqual({r['id'] for r in rows},{'DGS2','DGS10','DFII10'})
        self.assertEqual(rows[-1]['change'],.01)
        self.assertEqual(rows[-1]['yield_windows']['7']['change_bp'],2)
        self.assertEqual(rows[-1]['yield_windows']['30']['baseline_date'],'2026-11-24')
        self.assertEqual(rows[0]['yield_windows']['30']['change_bp'],0)

    def test_overlap_mismatch(self):
        with self.assertRaises(ValueError):
            fetch_treasury(NOW,[dict(id='DFII10',asof='2026-12-23',unit='%',value=9)],XML)

    def test_missing_base_is_not_zero(self):
        d=date(2026,12,24)
        self.assertFalse(windows({d:4.2,date(2026,12,16):4.1},d))
        with self.assertRaises(ValueError):
            parse_curve(b'<root/>','daily_treasury_yield_curve','202612')

    def test_stale_fred_uses_verified_curve(self):
        from modules.monitor.macro_dashboard import fetch_fred
        sample=fetch_treasury(NOW,[],XML)
        with patch('modules.monitor.macro_dashboard._fetch_fred_only',return_value=[dict(id='DGS2',asof='2020-01-01')]), \
             patch('modules.ingestion.treasury_curve.fetch_treasury',return_value=sample) as call:
            self.assertEqual(fetch_fred(),sample)
            call.assert_called_once()
