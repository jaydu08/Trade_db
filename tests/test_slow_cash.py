from datetime import date
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch
from modules.monitor.slow_trend import trading_value,attach_turnover,sessions


class SlowCash(TestCase):
    def setUp(self):
        self.r=dict(amount_timestamp='2026-12-25 15:00:01',symbol='600519',prices=[1]*60,volume=[100]*40+[200]*20,amount=300)

    def test_observed_and_fallback_windows_never_mixed(self):
        r=self.r
        self.assertEqual(trading_value(r),(200,2,False,False))
        r['cash_observed']=[100]*20+[300]*20
        self.assertEqual(trading_value(r),(300,3,True,True))
        r['cash_observed'][0]=None
        self.assertEqual(trading_value(r),(300,2,True,False))
        for bad in (None,0,True,float('inf'),float('nan'),-100):
            r['cash_observed'][-2]=bad
            self.assertEqual(trading_value(r),(200,2,False,False))

    def test_freeze_only_same_close(self):
        day=date(2026,12,25)
        days=sessions('CN',day,40)
        records={('600519',str(d)):(1,300,'provider','stamp') for d in days[:-1]}
        records['600519',str(days[1])]=(2,50,'wrong','stamp')
        with patch('modules.ingestion.session_amounts.lookup',return_value=records):
            attach_turnover(Path('.'),dict(market='CN',rows=[self.r]),day)
        self.assertEqual(self.r['cash_provider'][-1],'Tencent EOD')
        self.assertIsNone(self.r['cash_observed'][1])
        self.assertEqual(trading_value(self.r),(300,2,True,False))

    def test_intraday_amount_cannot_be_promoted_by_history_fallback(self):
        from modules.monitor.slow_trend import closed_quote
        end=date(2026,12,24)
        q={'timestamp':'2026-12-24 10:30:00','volume':1400}
        self.assertFalse(closed_quote(q,'HK',end,confirmed_daily=True))
        q['timestamp']='2026-12-24 12:08:08'
        self.assertFalse(closed_quote(q,'HK',end))
        self.assertTrue(closed_quote(q,'HK',end,confirmed_daily=True))
        self.r.update(amount_timestamp='2026-12-25 14:47:00')
        with patch('modules.ingestion.session_amounts.lookup',return_value={}):
            attach_turnover(Path('.'),dict(market='CN',rows=[self.r]),date(2026,12,25))
        self.assertIsNone(self.r['cash_observed'][-1])
