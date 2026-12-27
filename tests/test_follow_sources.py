"""Offline regression tests for the independent risk surveillance paths."""
from datetime import datetime, date
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from modules.monitor import follow_sources as fs

END=date(2026,12,24)
DAYS=fs.sessions('US',END,25)
NY=ZoneInfo('America/New_York')


def chart(symbol='AB',kind='EQUITY',px=None):
    prices=px or [10]*25
    bars=dict(close=prices,volume=[100]*25,low=[p-.1 for p in prices],high=[p+.1 for p in prices])
    return dict(meta=dict(symbol=symbol,instrumentType=kind,currency='USD',exchangeTimezoneName=NY.key),
                timestamp=[datetime.combine(d,datetime.min.time(),tzinfo=NY).timestamp() for d in DAYS],
                indicators=dict(quote=[bars]))


class FollowSources(unittest.TestCase):
    def test_no_bars_without_shares_and_daily_calendar(self):
        bars={d:(10,100) for d in DAYS}
        row=fs._pack('AB',DAYS,bars,['fixture'])
        self.assertEqual(len(row['prices']),25)
        self.assertEqual(row['coverage'],'price_volume_only')
        self.assertNotIn('amount',row)
        del bars[DAYS[0]]
        self.assertIsNone(fs._pack('AB',DAYS,bars,['fixture']))
        for volume in (0,-1,float('nan'),.5,True):
            with self.assertRaises(ValueError):
                fs._bar(10,volume)

    def test_offline_cash_shares_are_not_turnover(self):
        with tempfile.TemporaryDirectory() as folder:
            cash={('AB',str(d)):(10,990,'Tencent',str(END),100) for d in DAYS}
            with patch.object(fs.us_turnover,'lookup',return_value=cash),patch.object(fs,'_get_chart') as network:
                rows=fs.paths(Path(folder),'US',END,['AB','VXX','GBTC'])
                self.assertEqual(list(rows),['AB'])
                self.assertEqual(rows['AB']['volume'],[100]*25)
                network.assert_not_called()

    def test_us_needs_three_anchors_including_end(self):
        q=chart()
        anchors={d:(10,100) for d in DAYS[-3:]}
        result,confirmed,split=fs._supplement('US','AB',DAYS,anchors,q)
        self.assertEqual(len(result),25)
        self.assertFalse(confirmed or split)
        for bad in ({d:(10,100) for d in DAYS[-5:-1]}, {d:(10,100) for d in DAYS[-2:]},
                    anchors|{END:(11,100)}, {d:(10,200) for d in DAYS[-5:]}):
            self.assertFalse(fs._supplement('US','AB',DAYS,bad,q)[0])
        for invalid in (chart('CD'),chart(kind='ETF')):
            with self.assertRaises(ValueError):
                fs._chart('US','AB',invalid,DAYS)

    def test_extreme_moves_need_both_endpoints(self):
        prices=[10]*10+[20]*15
        cash={d:(p,100) for d,p in zip(DAYS,prices)}
        self.assertIsNone(fs._pack('AB',DAYS,cash,['fixture']))
        q=chart(px=prices)
        bars,verified,split=fs._supplement('US','AB',DAYS,cash,q)
        self.assertTrue(verified)
        self.assertFalse(split)
        self.assertEqual(bars,cash)
        del cash[DAYS[9]]
        self.assertFalse(fs._supplement('US','AB',DAYS,cash,q)[0])

    def test_do_not_mix_raw_and_split_adjusted_prices(self):
        cash={d:(80 if i<10 else 10,100) for i,d in enumerate(DAYS)}
        q=chart()
        q['events']={'splits':{'example':dict(date=q['timestamp'][10],numerator=8,denominator=1)}}
        bars,verified,split=fs._supplement('US','AB',DAYS,cash,q)
        self.assertTrue(split)
        self.assertFalse(verified)
        self.assertEqual(bars[DAYS[0]],(80,100))

    def test_baostock_stops_on_suspend_and_wrong_units(self):
        fields='date code close low high volume amount adjustflag tradestatus'.split()
        bar=[str(END),'sh.600000',10,9,11,100,1010,'3','1']
        parse=lambda x: fs._bao_series('600000',DAYS,fields,[x])
        self.assertEqual(parse(bar),{END:(10,100)})
        self.assertEqual(parse(bar[:-1]+['0']),{})
        for ix,bad in ((1,'sh.600001'),(6,100_000),(7,'2')):
            corrupted=bar.copy()
            corrupted[ix]=bad
            with self.assertRaises(ValueError):
                parse(corrupted)

    def test_hkex_shares_on_first_line_only(self):
        raw=b'''<pre>DATE: 24 DEC 2026 (THURSDAY)
MAIN BOARD AND TRADING ONLY STOCKS
<a name = "quotations">QUOTATIONS</a>
 CODE NAME OF STOCK CUR PRV.CLO./ ASK/ HIGH/ SHARES TRADED/
                        CLOSING BID LOW TURNOVER ($)
*   5 EXAMPLE            HKD    15.00   16.30    16.50   10,000
                               16.20   16.10    16.10  163,211
<a name = "sales_all">SALES RECORDS FOR ALL STOCKS</a>'''
        self.assertEqual(fs._hk_daily(raw,END),{'00005':(16.2,10000)})
        self.assertEqual(fs._hk_daily(raw,DAYS[-2]),{})
        self.assertEqual(fs._hk_daily(raw.replace(b'HKD',b'CNY'),END),{})

    def test_alias_conflicts_rejected(self):
        q=chart()
        q['timestamp'][-1]=q['timestamp'][-2]
        with self.assertRaises(ValueError):
            fs._chart('US','AB',q,DAYS)
        self.assertFalse(fs._agree('HK',10.0,10.005))
        self.assertTrue(fs._agree('US',8.29,8.2849998))
        self.assertFalse(fs._agree('US',8.29,8.28))


    def test_hk_rotation_only_downloads_the_new_trading_day(self):
        days=fs.sessions('HK',END,26)
        yesterday=days[-2]
        previous={str(d):{'00700':[100,500]} for d in days[:-1]}
        def read(path,market,d):
            return previous if d==yesterday else {}
        with tempfile.TemporaryDirectory() as t, patch.object(fs,'_load',side_effect=read), \
                patch.object(fs,'endpoint',return_value=END),patch.object(fs,'_save') as save, \
                patch.object(fs,'_hk_get',return_value={'00700':(101,600)}) as get:
            result=fs.paths(Path(t),'HK',END,['00700'],online=True)
            self.assertEqual(get.call_count,1)
            self.assertEqual(get.call_args.args[0],END)
            self.assertEqual(result['00700']['volume'],[500]*24+[600])
            self.assertEqual(save.call_count,1)
            self.assertNotIn(str(days[0]),save.call_args.args[3])

    def test_retrospective_requests_are_read_only(self):
        with tempfile.TemporaryDirectory() as t,patch.object(fs,'endpoint',return_value=DAYS[-2]), \
                patch.object(fs,'_get_chart') as get:
            self.assertEqual(fs.paths(Path(t),'US',END,['AB'],online=True),{})
            get.assert_not_called()
            self.assertFalse(fs._folder(Path(t)).exists())

    def test_quote_and_shares_bind_unidentified_sina_response(self):
        import json
        days=fs.sessions('CN',END,25)
        rows=[dict(day=str(d),close=10,low=9,high=11,volume=1000) for d in days]
        text='var data=('+json.dumps(rows)+');'
        q=dict(provider='Tencent',timestamp=str(END)+' 15:02:00',volume=1000,price=10,prev_close=10)
        self.assertEqual(len(fs._sina_series(text,days,q)),25)
        self.assertFalse(fs._sina_series(text,days,dict(q,volume=100)))
        self.assertFalse(fs._sina_series(text,days,dict(q,prev_close=11)))
        self.assertFalse(fs._sina_series(text,days,dict(q,timestamp=str(DAYS[-2])+' 15:01:00')))


    def test_cn_rollover_requires_a_confirmed_previous_close(self):
        days=fs.sessions('CN',END,26)
        prior=days[-2]
        old={str(d):{'600060':[10,600,fs.BAO]} for d in days[:-1]}
        def read(path,market,d):
            return old if d==prior else {}
        q=dict(provider='Tencent',timestamp=str(END)+' 15:03:00',symbol='600060',volume=900,price=11,prev_close=10)
        with tempfile.TemporaryDirectory() as t, patch.object(fs,'_load',side_effect=read), \
                patch.object(fs,'endpoint',return_value=END),patch.object(fs,'_save'), \
                patch('modules.ingestion.tencent_quote.fetch_quotes',return_value={'600060':q}), \
                patch.object(fs,'_bao_batch',return_value={}) as bao:
            result=fs.paths(Path(t),'CN',END,['600060'],online=True)
            self.assertEqual(result['600060']['prices'][-1],11)
            self.assertEqual(result['600060']['volume'][-1],900)
            bao.assert_not_called()
            q['prev_close']=9
            self.assertEqual(fs.paths(Path(t),'CN',END,['600060'],online=True),{})
            self.assertEqual(bao.call_count,1)
