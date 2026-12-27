import io,json,sys,tempfile,unittest,zipfile
from datetime import datetime,timezone
from pathlib import Path
from unittest.mock import patch
sys.path[:0]=[str(Path(__file__).resolve().parents[1]),str(Path(__file__).resolve().parents[1]/'scripts')]
from agent_quote_metrics import quote_metrics,matched_amount
from modules.ingestion.official_rates import parse_package,merge_rates,expected_observation
from generate_agent_snapshot import expected_h15_observation,macro_freshness

def package(status='A',unit='Percent:_Per_Year'):
    from modules.ingestion.official_rates import SERIES
    parts=['<root xmlns:x="urn:test"><Prepared>2026-12-18T16:40:02</Prepared>']
    for name,(_,_,instrument,maturity) in SERIES.items():
        parts.append(f'<x:Series SERIES_NAME="{name}" FREQ="9" INSTRUMENT="{instrument}" MATURITY="{maturity}" UNIT="{unit}" UNIT_MULT="1">')
        parts.extend([f'<x:Obs OBS_STATUS="A" OBS_VALUE="4" TIME_PERIOD="2026-12-16"/>',
                      f'<x:Obs OBS_STATUS="{status}" OBS_VALUE="4.1" TIME_PERIOD="2026-12-17"/>',
                      '<x:Obs OBS_STATUS="ND" OBS_VALUE="-9999" TIME_PERIOD="2026-12-18"/>',
                      '<x:Obs OBS_STATUS="A" OBS_VALUE="5" TIME_PERIOD="2099-01-01"/></x:Series>'])
    parts.append('</root>');out=io.BytesIO()
    with zipfile.ZipFile(out,'w',zipfile.ZIP_DEFLATED) as archive:archive.writestr('H15_data.xml',''.join(parts))
    return out.getvalue()

class QuoteRateRecoveryTests(unittest.TestCase):
    def test_quote_amount_is_same_price_quote_and_missing_zero_remain_null(self):
        for m,unit in [('CN','CNY'),('HK','HKD')]:
            q=quote_metrics(m,dict(amount=100,provider='Tencent',volume=10),'2026-12-21T16:10:00+08:00','2026-12-21T19:00:00+08:00')
            row=dict(q,price=10)
            self.assertEqual(matched_amount(m,'2026-12-21',row)['amount'],100)
            self.assertEqual(q['amount_unit'],unit)
            for value in [None,0,-1,float('nan')]:
                missing=quote_metrics(m,dict(amount=value),'2026-12-21','2026-12-21')
                self.assertIsNone(missing['amount']);self.assertTrue(missing['amount_missing_reason'])
    def test_bar_join_requires_same_session_and_close_and_currency(self):
        bar=dict(amount=123,close=10,source='heatmap',updated_at='2026-12-21T10:00:00+00:00')
        row=dict(price=10,observed_at='2026-12-21T16:00:00+08:00')
        self.assertEqual(matched_amount('CN','2026-12-21',row,bar,'2026-12-21')['amount'],123)
        self.assertIsNone(matched_amount('CN','2026-12-21',row,bar,'2026-12-18')['amount'])
        self.assertIsNone(matched_amount('CN','2026-12-21',dict(row,price=11),bar,'2026-12-21')['amount'])
        self.assertIsNone(matched_amount('HK','2026-12-21',dict(row,amount=100,amount_unit='CNY'))['amount'])
    def test_official_package_exact_series_units_missing_observations_and_dates(self):
        now=datetime(2026,12,21,12,tzinfo=timezone.utc);rows=parse_package(package(),now)
        self.assertEqual({r['id'] for r in rows},{'DGS2','DGS10','DFII10'})
        self.assertTrue(all(r['asof']=='2026-12-17' and r['value']==4.1 for r in rows))
        self.assertTrue(all(r['change']==.1 and r['change_unit']=='percentage_points' for r in rows))
        self.assertTrue(all(len(r['raw_sha256'])==64 for r in rows))
        self.assertTrue(all(r['asof']=='2026-12-16' for r in parse_package(package(status='ND'),now)))
        with self.assertRaisesRegex(ValueError,'unit mismatch'):parse_package(package(unit='basis_points'),now)
        self.assertTrue(macro_freshness('DGS2','2026-12-17',now.timestamp(),now)[1])
    def test_official_calendar_matches_existing_h15_policy(self):
        for stamp in ['2026-12-21T12:00:00+00:00','2026-12-21T22:00:00+00:00','2026-11-11T22:00:00+00:00','2026-12-25T22:00:00+00:00']:
            now=datetime.fromisoformat(stamp);self.assertEqual(expected_observation(now),expected_h15_observation(now))
    def test_partial_source_does_not_refresh_other_series_or_regress_date(self):
        old=[dict(id='DGS2',asof='2026-12-18',value=4.2),dict(id='DTWEXBGS',asof='2026-12-16',value=100)]
        new=[dict(id='DGS2',asof='2026-12-17',value=4.1,source_checked_at='new')]
        result={r['id']:r for r in merge_rates(old,new,100)}
        self.assertEqual(result['DGS2']['asof'],'2026-12-18');self.assertNotEqual(result['DTWEXBGS']['source_checked_at'],'new')
    def test_fred_denial_uses_official_source_without_proxy_or_key(self):
        from modules.monitor.macro_dashboard import fetch_fred
        rows=[dict(id=x,asof='2026-12-17',value=4) for x in ['DGS2','DGS10','DFII10']]
        with patch('modules.monitor.macro_dashboard._fetch_fred_only',side_effect=RuntimeError('HTTP 403')), patch('modules.ingestion.treasury_curve.fetch_treasury',side_effect=ValueError('no feed')), patch('modules.ingestion.official_rates.fetch_official_rates',return_value=rows):
            found=fetch_fred();self.assertEqual(len(found),3);self.assertIn('403',found[0]['fallback_reason'])

    def test_supplement_both_aliases_without_reranking_or_changing_stock_prices(self):
        from repair_agent_quote_rates import supplement
        import copy
        now=datetime.fromisoformat('2026-12-21T22:00:00+08:00')
        row=dict(market='CN',symbol='000001',price=10,change_pct=-5,amount=None,session_date='2026-12-21',source_checked_at='2026-12-21T19:00:00+08:00')
        old=dict(archive_date='2026-12-21',generated_at='2026-12-21T19:15:00+08:00',overview=dict(macro=[dict(id=x,observed_at='2026-12-16') for x in ['DGS2','DGS10','DFII10']]),source_health=[],
                 anomalies=dict(stocks_down=[copy.deepcopy(row)]),market_anomalies=dict(stocks_down=[copy.deepcopy(row)]))
        rates=[dict(id=x,observed_at='2026-12-17',official_series=x,raw_sha256='a'*64,source_checked_at=now.isoformat(),stale=True) for x in ['DGS2','DGS10','DFII10']]
        q=dict(price=10,pct_chg=-5,amount=999,timestamp='2026-12-21 16:00:00',provider='Tencent')
        result,_=supplement(old,{'CN':{'000001':q}},rates,now)
        for key in ['anomalies','market_anomalies']:
            r=result[key]['stocks_down'][0];self.assertEqual(r['amount'],999);self.assertEqual(r['price'],10)
            self.assertEqual(r['source_checked_at'],row['source_checked_at'])
        self.assertIsNone(old['anomalies']['stocks_down'][0]['amount'])
        q['price']=11;result,_=supplement(old,{'CN':{'000001':q}},rates,now)
        self.assertIsNone(result['anomalies']['stocks_down'][0]['amount'])
        self.assertEqual(result['anomalies']['stocks_down'][0]['amount_missing_reason'],'same_session_price_conflict')

if __name__=='__main__':unittest.main()
