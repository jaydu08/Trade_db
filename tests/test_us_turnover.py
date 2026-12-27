from collections import Counter
from datetime import date,datetime,timezone,timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from modules.ingestion import us_turnover as cash
from modules.monitor.slow_trend import sessions,trading_value,attach_turnover

DAY=date(2026,12,24)
CHECK=datetime.fromisoformat('2026-12-24T18:05:00+00:00')
DAYS=sessions('US',DAY,40)


def first(d=DAY,s='TEST',**kwargs):
    now=cash.us_close_at(d)+timedelta(minutes=1)
    row=dict(symbol=s,session_date=str(d),price=10,volume=100,amount=1001,high=11,low=9,
             observed_at=now.isoformat(),collected_at=(now+timedelta(seconds=2)).isoformat(),
             provider='Tencent')
    return dict(row,**kwargs)


def daybar(d=DAY,**kwargs):
    return dict(dict(d=str(d),c='10',v='100',l='9',h='11',a='1002'),**kwargs)


class DollarTurnover(unittest.TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.history=dict(symbol='TEST',volume=[100]*60,prices=[10]*60,amount=1001)
        self.data=dict(market='US',session_date=str(DAY),rows=[self.history])
        self.raw=dict(symbol='TEST',checked_at=CHECK.isoformat(),rows=[daybar(d) for d in DAYS])
        self.observed={('TEST',str(d)):(10,1001,cash.PRIMARY,CHECK.isoformat()) for d in DAYS[-5:-1]}

    def validate(self):
        return cash.validated_history('TEST',self.raw,self.history,DAYS,self.observed,CHECK)

    def archive(self,d=DAY,items=None):
        directory=self.root/'data/agent_us_closes'
        directory.mkdir(parents=True,exist_ok=True)
        (directory/f'{d}.json').write_text(json.dumps(dict(quality='ok',session_date=str(d),
            generated_at=CHECK.isoformat(),items=items if items is not None else [first(d)])))

    def test_half_day_aware_time_cutoff_alias_and_idempotency(self):
        self.archive(items=[first(s='105.TEST'),first(s='106.TEST'),first(s='106.BRK.B')])
        self.assertEqual(cash.sync_archives(self.root,DAY,CHECK),2)
        self.assertEqual(cash.sync_archives(self.root,DAY,CHECK),0)
        self.assertEqual(cash.lookup(self.root,DAYS,['TEST'],CHECK-timedelta(minutes=5)),{})
        hit=cash.lookup(self.root,DAYS,['105.TEST','BRK','107.BRK.B'],CHECK)
        self.assertEqual(set(hit),{('TEST',str(DAY)),('BRK.B',str(DAY))})
        self.assertEqual(hit['TEST',str(DAY)][:3],(10,1001,cash.PRIMARY))
        self.assertEqual(cash.lookup(self.root,[DAY+timedelta(days=1)],['TEST'],CHECK),{})

    def test_reject_vendor_estimates_wrong_units_and_time(self):
        for bad in (dict(price=12),dict(amount=1),dict(amount=0),dict(amount=float('nan')),
                    dict(volume=0),dict(volume=True),dict(currency='HKD'),dict(provider='unknown'),
                    dict(amount_basis='volume_times_price'),dict(session_scope='premarket'),
                    dict(session_date='2026-12-23'),dict(collected_at='2026-12-24T18:10:00+00:00'),
                    dict(observed_at='2026-12-24T12:59:59-05:00'),dict(observed_at='2026-12-24T13:00:00')):
            self.assertEqual(cash._primary(DAY,[first(**bad)],CHECK),[],bad)
        self.assertEqual(cash._primary(DAY,[first(),first(s='105.TEST',amount=1003)],CHECK),[])

    def test_untrusted_callback_not_executed(self):
        rows=json.dumps([daybar(),daybar(DAYS[0])])
        parsed=cash.parse_history('TEST','/*callback*/var data=('+rows+');',CHECK,{str(DAY)})
        self.assertEqual(parsed['rows'],[daybar()])
        for text in ['var data=(x);','var data=('+rows+');run();','<html>oops</html>']:
            with self.assertRaises(ValueError):
                cash.parse_history('TEST',text,CHECK,{str(DAY)})
        with self.assertRaises(ValueError):
            cash.parse_history('BRK.B','var data=('+rows+');',CHECK,{str(DAY)})

    def test_same_price_size_and_three_independent_overlaps(self):
        self.assertEqual(len(self.validate()),35)
        self.raw['rows'][0]['a']='2000'
        self.raw['rows'][1]['v']='101'
        self.raw['rows'][2]['c']='10.01'
        self.raw['rows'].append(daybar(DAYS[3],a='1003'))
        bars=self.validate()
        self.assertEqual(len(bars),31)
        self.assertNotIn(str(DAY),[r[0] for r in bars])
        self.assertEqual(bars[0][4],1002)
        self.observed.popitem()
        self.observed.popitem()
        self.assertEqual(self.validate(),[])

    def test_identity_and_overlapping_cash_conflict(self):
        self.raw['symbol']='OTHER'
        self.assertEqual(self.validate(),[])
        self.raw['symbol']='TEST'
        self.observed['TEST',str(DAYS[-2])]=(10,1070,cash.PRIMARY,CHECK.isoformat())
        self.assertEqual(self.validate(),[])
        self.raw['checked_at']=(CHECK+timedelta(minutes=1)).isoformat()
        self.assertEqual(self.validate(),[])

    def test_history_stays_dated_and_real_cash_has_priority(self):
        for d in DAYS[-5:]:
            self.archive(d)
        self.assertEqual(cash.sync_archives(self.root,DAY,CHECK),5)
        (self.root/'TEST.json').write_text(json.dumps(self.raw))
        with patch('modules.monitor.slow_trend.features',return_value=[self.history]), \
                patch('requests.Session.get',side_effect=AssertionError('unexpected network')):
            self.assertEqual(cash.supplement(self.root,self.data,DAY,raw_dir=self.root)['stored'],35)
            self.assertEqual(cash.supplement(self.root,self.data,DAY,raw_dir=self.root)['stored'],0)
        attach_turnover(self.root,self.data,DAY)
        self.assertEqual(self.history['cash_observed'],[1002]*35+[1001]*5)
        self.assertEqual(trading_value(self.history),(1002,1,True,True))
        self.history['volume'][-1]=130
        attach_turnover(self.root,self.data,DAY)
        self.assertIsNone(self.history['cash_observed'][-1])
        self.assertEqual(trading_value(self.history)[2:],(False,False))

    def test_overlay_adds_no_prices_preserves_valid_amount(self):
        self.archive(items=[first(),first(s='ALT'),first(s='MISS'),first(s='OLD')])
        cash.sync_archives(self.root,DAY,CHECK)
        panel={'TEST':{DAY:(10,None,4,'price')},'ALT':{DAY:(10,1100,4,'price')},
               'MISS':{},'OLD':{DAY:(8,None,4,'price')}}
        counts=Counter()
        cash.overlay(self.root,panel,DAYS,CHECK,counts)
        self.assertEqual(panel['TEST'][DAY][1:5],(1001,4,'price',cash.PRIMARY))
        self.assertEqual(panel['ALT'][DAY][1],1100)
        self.assertFalse(panel['MISS'])
        self.assertIsNone(panel['OLD'][DAY][1])
        self.assertEqual(counts,{'supplemental_amounts':1,'amount_close_mismatch':1})

    def test_live_does_not_synthesize_or_fetch(self):
        q=dict(symbol='TEST',price=10,volume=100,amount=1001,day_low=9,high=11,provider='Tencent',
               currency='USD',amount_basis='provider_reported',timestamp='2026-12-24 13:00:01',
               timestamp_timezone='America/New_York',session_scope='regular')
        for bad in [dict(amount=None),dict(amount=100),dict(currency='CNY'),dict(symbol='ANOTHER'),
                    dict(timestamp='2026-12-24 12:59:00'),dict(session_scope='extended')]:
            self.assertEqual(cash.save_live(self.root,DAY,{'TEST':dict(q,**bad)},CHECK),0)
        self.assertEqual(cash.save_live(self.root,DAY,{'TEST':q},CHECK),1)
        self.assertEqual(cash.save_live(self.root,DAY,{'TEST':dict(q,amount=1011)},CHECK),0)
        self.assertEqual(cash.lookup(self.root,DAYS,['TEST'],CHECK)['TEST',str(DAY)][1],1001)

    def test_mismatched_primary_does_not_block_matching_history(self):
        for d in DAYS[-5:]:
            self.archive(d)
        d=DAYS[0]
        self.archive(d,[first(d,volume=100.2)])
        cash.sync_archives(self.root,DAY,CHECK)
        (self.root/'TEST.json').write_text(json.dumps(self.raw))
        with patch('modules.monitor.slow_trend.features',return_value=[self.history]):
            self.assertEqual(cash.supplement(self.root,self.data,DAY,raw_dir=self.root)['stored'],35)
        attach_turnover(self.root,self.data,DAY)
        self.assertEqual(self.history['cash_observed'][0],1002)
        self.assertEqual(self.history['cash_provider'][0],cash.HISTORY)
        self.assertEqual(cash.lookup(self.root,DAYS,['TEST'],CHECK)['TEST',str(d)][2],cash.PRIMARY)

    def test_transient_failures_advance_and_rate_limit_pauses_source(self):
        from requests import Timeout
        from unittest.mock import Mock
        self.data['rows']=[dict(self.history,symbol=s) for s in ('A','B','C','D')]
        with patch('modules.monitor.slow_trend.features',return_value=self.data['rows']), \
             patch('time.sleep'),patch('requests.Session.get',side_effect=[Timeout(),Mock(status_code=429)]) as get:
            self.assertEqual(cash.supplement(self.root,self.data,DAY,limit=1)['errors'],1)
            self.assertEqual(cash.supplement(self.root,self.data,DAY,limit=1)['stopped'],1)
            self.assertEqual(cash.supplement(self.root,self.data,DAY)['requested'],0)
            self.assertEqual([c.kwargs['params']['symbol'] for c in get.call_args_list],['A','B'])

    def test_bad_cash_does_not_enter_slow_pool_even_when_cache_unwritable(self):
        from modules.monitor import slow_trend as slow
        sym=['A'+chr(65+i//26)+chr(65+i%26) for i in range(50)]
        quotes={s:dict(symbol=s,amount=1001,price=10,volume=100,day_low=9,high=11,provider='Tencent',
                currency='USD',amount_basis='provider_reported',timestamp='2026-12-24 13:00:01',market_cap=1e11,
                timestamp_timezone='America/New_York',session_scope='regular',prev_close=10) for s in sym}
        quotes[sym[0]]['amount']=1e18
        prior=dict(session_date=str(DAYS[-2]),market='US',counts={'sampled':50},
                   rows=[dict(self.history,symbol=s) for s in sym])
        with patch.object(slow,'universe',return_value=(dict.fromkeys(sym,'Example'),{})), \
                patch.object(slow,'fetch_quotes',return_value=quotes),patch.object(slow,'us_counters',return_value={}), \
                patch.object(cash,'save_bars',side_effect=OSError('unwritable')), \
                patch.object(slow,'datetime') as clock, self.assertLogs(slow.__name__):
            clock.now.return_value=CHECK
            clock.fromisoformat.side_effect=datetime.fromisoformat
            result=slow.gather(self.root,'US',DAY,prior)
        self.assertEqual(len(result['rows']),49)
        self.assertNotIn(sym[0],{x['symbol'] for x in result['rows']})

    def test_real_adapter_requires_echoed_listing_currency_and_shares_for_cash(self):
        from modules.ingestion.tencent_quote import parse_quotes
        fields=['']*46
        for i,v in {1:'Test',2:'TEST.OQ',3:'10',4:'9',5:'10',6:'100',
                    30:'2026-12-24 13:00:03',32:'1',33:'11',34:'9',35:'USD',36:'100',37:'1001'}.items():
            fields[i]=v
        for i,value,good in [(2,'TEST.OQ',True),(2,'XXX.OQ',False),(35,'HKD',False),(36,'20',False)]:
            f=fields[:]
            f[i]=value
            original='v_usTEST="'+'~'.join(f)+'";'
            q=parse_quotes(original,{'usTEST':'TEST'},'US')
            self.assertEqual(q['TEST']['price'],10)
            self.assertEqual(bool(cash.live_bars(DAY,q,CHECK)),good)
