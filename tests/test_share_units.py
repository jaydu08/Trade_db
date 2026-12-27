from datetime import date
from unittest.mock import patch,Mock
import unittest

from modules.ingestion.tencent_quote import parse_quotes
from modules.monitor.slow_trend import history,normalize_history,sessions

class UnitTests(unittest.TestCase):
    def test_consistent_units(self):
        for code,v,amt,expected in [('sh688981',34668432,396078,34668432),('sh689009',12173430,42730,12173430),
                                    ('sh600519',20681,316658,2068100),('sz000001',800925,96821,80092500)]:
            fields=['0']*48
            fields[3]=fields[4]='100'
            fields[6],fields[37],fields[30]=str(v),str(amt),'20261225150000'
            quote=parse_quotes(f'v_{code}="'+'~'.join(fields)+'"',{code:code},'CN')[code]
            self.assertEqual(quote['volume'],expected)
            self.assertEqual(quote['amount'],amt*10000)
            response=Mock()
            response.json.return_value={'data':{code:{'day':[['2026-12-25',0,100,0,0,v]]}}}
            with patch('modules.monitor.slow_trend.requests.get',return_value=response):
                self.assertEqual(history('CN',code)[date(2026,12,25)][1],expected)

    def test_migrate_only_consistent_evidence_once(self):
        days=sessions('CN',date(2026,12,25),60)
        quotes={('688981',str(d)):(10,1000,'x','t') for d in days[-30:]}
        row=dict(symbol='688981',prices=[10]*60,volume=[10000]*60)
        data=dict(market='CN',session_date=str(days[-1]),rows=[row])
        bars={d:(10,100) for d in days}
        bars[days[0]]=(10,300)
        with patch('modules.ingestion.session_amounts.lookup',return_value=quotes),patch(
                'modules.monitor.slow_trend.history',return_value=bars) as fetch,patch('time.sleep'):
            bars[days[-1]]=(10,10000)
            row['volume'][-1]=100
            with self.assertRaises(ValueError):normalize_history(None,data)
            bars[days[-1]]=(10,100)
            normalize_history(None,data)
            normalize_history(None,data)
            self.assertEqual(row['volume'],[300]+[100]*59)
            self.assertEqual(fetch.call_count,2)
