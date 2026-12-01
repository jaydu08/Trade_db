import json,math,sys,tempfile,unittest
from pathlib import Path
from datetime import datetime,timezone
from unittest.mock import patch
import pandas as pd
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from modules.quant.cyb_iv import Collector,interpolate,option_rows,solve_term,view
from modules.quant.store import Store
from modules.quant.presentation import build
from modules.quant.export import summary


class CybIVTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.store=Store(self.tmp.name);self.addCleanup(self.store.db.close)

    def test_real_nov30_pair_replay_and_total_variance(self):
        a=solve_term(2.557,2.55,.1099,.1208,23)
        b=solve_term(2.557,2.55,.1666,.1854,58)
        self.assertAlmostEqual(interpolate([a,b]),44.6158925602833,places=8)
        self.assertLess(abs(a['repricing_residual']),1e-12)
        with self.assertRaises(ValueError):interpolate([a])
        with self.assertRaises(ValueError):solve_term(2.557,2.55,1,.01,23)
        self.assertGreater(interpolate([dict(days=1,iv_percent=50),dict(days=34,iv_percent=40)]),40)

    def test_jsonp_is_parsed_without_execution_and_invalid_data_rejected(self):
        self.assertEqual(option_rows('/*script*/([{"d":"2026-11-30","c":"0.1099"}]);'),{'2026-11-30':.1099})
        for text in ['(null);','({"error":1});','broken','([{"d":"2026-11-30","c":"1"},{"d":"2026-11-30","c":"2"}]);']:
            with self.assertRaises(ValueError):option_rows(text)

    def test_exact_date_prices_required_and_strike_scale_and_underlying_filtered(self):
        c=Collector(self.store,datetime(2026,12,1,tzinfo=timezone.utc))
        records=[dict(合约代码=f'159915{k}{m}M002550',合约编码=m+k) for k in 'CP' for m in ['2612','2701']]
        records.append(dict(合约代码='510050C2612M002550',合约编码='wrong'))
        meta={'source':'test'}
        def fetch(key,*args,**kw):
            if key.startswith('catalog'):return dict(records=records,meta=meta)
            if key=='active':return dict(records=[dict(v,到期日='2026-12-23' if '2612' in v['合约代码'] else '2027-01-27') for v in records],meta=meta)
            close={'2612C':.1099,'2612P':.1208,'2701C':.1666,'2701P':.1854}[key[7:]]
            return dict(prices={'2026-11-30':close},meta=meta)
        with patch.object(c,'fetch',side_effect=fetch):
            r=c.calculate('2026-11-30',{'2026-11-30':2.557},meta)
        self.assertAlmostEqual(r['value'],44.6158925602833)
        self.assertEqual(r['terms'][0]['strike'],2.55)
        with patch.object(c,'fetch',side_effect=fetch),patch.object(c,'expiry',side_effect=lambda month,spots:'2026-12-31' if month=='2612' else '2027-01-27'):
            approximate=c.calculate('2026-11-30',{'2026-11-30':2.557},meta)
        self.assertEqual(approximate['tenor_method'],'nearest_31_35d_flat_iv_approximation')
        self.assertEqual(len(approximate['terms']),1);self.assertEqual(approximate['terms'][0]['days'],31)
        with patch.object(c,'fetch',side_effect=fetch),patch.object(c,'expiry',return_value='2027-01-27'),self.assertRaisesRegex(ValueError,'exceeds 35'):
            c.calculate('2026-11-30',{'2026-11-30':2.557},meta)
        c.memo['option-2612C']['prices']={}
        with patch.object(c,'fetch',side_effect=fetch),self.assertRaisesRegex(ValueError,'exact-date'):
            c.calculate('2026-11-30',{'2026-11-30':2.557},meta)

    def test_separate_storage_no_qvix_mixing_and_no_future_or_current_in_threshold(self):
        days=[str(d.date()) for d in pd.bdate_range(end='2026-11-30',periods=253)]
        prices={d:dict(close=100-i*.01) for i,d in enumerate(days)}
        self.store.merge('CYB','iv',{d:dict(value=1000) for d in days},{'source':'legacy'})
        self.assertIsNone(view(self.store,days[-1],prices)['q90_1y'])
        rows={d:dict(value=20) for d in days[:-1]};rows[days[-1]]=dict(value=50)
        rows['2026-12-02']=dict(value=999)
        self.store.merge('CYB','iv_atm30',rows,{'source':'new'})
        r=view(self.store,days[-1],prices)
        self.assertEqual(r['q90_1y'],20);self.assertEqual(r['percentile_1y'],1)
        self.assertTrue(r['pressure_state']);self.assertIsNone(r['backtest']);self.assertFalse(r['eligible_for_realtime_event'])
        self.assertEqual(self.store.series('CYB','iv')[days[-1]]['value'],1000)
        for d in days[:13]:self.store.db.execute('DELETE FROM series WHERE kind=? AND day=?',('iv_atm30',d))
        r=view(self.store,days[-1],prices);self.assertEqual(r['window']['valid'],239)
        self.assertIsNone(r['pressure_state']);self.assertIsNone(r['percentile_1y'])

    def test_missing_current_never_uses_last_available_value(self):
        self.store.merge('CYB','iv_atm30',{'2026-11-27':dict(value=50)},{'source':'new'})
        r=view(self.store,'2026-11-30',{'2026-11-27':dict(close=100),'2026-11-30':dict(close=101)})
        self.assertIsNone(r['value']);self.assertEqual(r['quality'],'missing');self.assertIsNone(r['pressure_state'])

    def test_ui_current_new_iv_and_stale_fallback_without_altering_legacy(self):
        m=dict(market='CYB',quality='ok',session_date='2026-11-30',price=100,iv_quality='stale',iv_last_session='2026-11-18',
               features=dict(close=100,ma_20=99,ma_200=150,ret_20=.01,rv_20=60,rv_percentile_1y=.98,rsi_14=50),
               iv_atm30=dict(quality='ok',session_date='2026-11-30',value=44.6,percentile_1y=.8,pressure_state=False))
        r=build(dict(markets=[m],signals=[]));self.assertFalse(r['issues'])
        self.assertEqual(r['markets'][0]['volatility']['value'],44.6)
        m['iv_atm30']['session_date']='2026-11-27'
        r=build(dict(markets=[m],signals=[]));self.assertEqual(r['markets'][0]['volatility']['source'],'RV')
        self.assertTrue(r['issues']);self.assertEqual(m['iv_quality'],'stale')

    def test_independent_metric_in_daily_weekly_monthly_and_compact_exports(self):
        from modules.quant.runtime import atomic
        now=datetime(2026,12,1,4,tzinfo=timezone.utc)
        metric=dict(value=44.6,session_date='2026-11-30',quality='ok',model_version='new',backtest=None)
        payload=dict(snapshot_id='test',generated_at=now.isoformat(),quality='partial',signals=[],markets=[dict(market='CYB',session_date='2026-11-30',quality='ok',iv_atm30=metric)])
        atomic(Path(self.tmp.name)/'data/quant/latest.json',payload)
        for days in [None,7,30]:
            r=summary(self.tmp.name,now,days=days);self.assertEqual(r['markets'][0]['iv_atm30'],metric)
            r=summary(self.tmp.name,now,days=days,compact=True);self.assertEqual(r['market_sessions']['CYB']['iv_atm30'],metric)
        payload['generated_at']='2026-11-30T00:00:00+00:00';atomic(Path(self.tmp.name)/'data/quant/latest.json',payload)
        r=summary(self.tmp.name,now)
        self.assertEqual(r['markets'][0]['iv_atm30']['quality'],'stale')
        self.assertIsNone(r['markets'][0]['iv_atm30']['pressure_state'])


if __name__=='__main__':unittest.main()
