import copy,json,sys,tempfile,unittest
from pathlib import Path
from datetime import datetime,timezone
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]));sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from repair_agent_hk_index_metrics import corrected,repair

class IndexMetricRepairTests(unittest.TestCase):
    def data(self):
        row=dict(market='HK',symbol='HSI',source='Tencent index quote',close=22000,change_pct=1,
                 volume=100.1234,turnover=100.123,volume_unit='shares',turnover_currency='HKD',data_asof='2026-12-14 16:10:00',quality='ok',stale=False)
        return dict(snapshot_id='2026-12-14-test',archive_date='2026-12-14',generated_at='2026-12-14T19:15:00+08:00',
                    overview=dict(markets=[dict(market='HK',major_indices=[row],major_index=copy.deepcopy(row),turnover=123456)]),
                    anomalies=dict(stocks_up=[dict(symbol='00700',price=345)],stocks_down=[]),source_health=[dict(domain='market_context_HK',quality='ok')])
    def test_changes_only_index_metrics_preserves_price_and_other_turnover_and_is_idempotent(self):
        old=self.data();before=copy.deepcopy(old);now=datetime(2026,12,15,tzinfo=timezone.utc)
        new=corrected(old,now,'backup','hash')
        self.assertEqual(old,before);self.assertEqual(new['overview']['markets'][0]['turnover'],123456)
        self.assertEqual(new['anomalies'],old['anomalies']);self.assertEqual(new['generated_at'],old['generated_at'])
        for key in ['major_indices','major_index']:
            row=new['overview']['markets'][0][key];row=row[0] if isinstance(row,list) else row
            self.assertEqual(row['close'],22000);self.assertIsNone(row['volume']);self.assertIsNone(row['turnover'])
            self.assertEqual(row['provider_raw_metrics']['field_6'],100.1234)
        self.assertIsNone(corrected(new,now,'backup','hash'))
    def test_original_and_health_backed_up_and_matching_latest_updated(self):
        with tempfile.TemporaryDirectory() as temp:
            repo=Path(temp);out=repo/'agent/v1';(out/'history').mkdir(parents=True);(out/'health').mkdir()
            old=self.data();raw=json.dumps(old).encode();path=out/'history/2026-12-14.json';path.write_bytes(raw)
            (out/'latest.json').write_bytes(raw);(out/'health/2026-12-14.json').write_text('{}')
            with patch('repair_agent_hk_index_metrics.audit',return_value=dict(failures=[],quality='ok')):
                paths=repair(repo,'2026-12-14',datetime(2026,12,15,tzinfo=timezone.utc))
            self.assertIn('agent/v1/latest.json',paths)
            revision=json.loads(path.read_bytes())['data_quality_revisions'][-1]
            self.assertEqual((repo/revision['original_path']).read_bytes(),raw)
            self.assertEqual(json.loads((out/'latest.json').read_bytes()),json.loads(path.read_bytes()))
            self.assertEqual(repair(repo,'2026-12-14',datetime(2026,12,15,tzinfo=timezone.utc)),[])

    def test_health_is_partial_with_unverified_metrics_but_price_is_not_stale(self):
        from agent_snapshot_health import audit
        with tempfile.TemporaryDirectory() as temp:
            old=self.data();old.update(schema_version='1.3',market_anomalies=dict(coverage=[]))
            now=datetime.fromisoformat(old['generated_at']);new=corrected(old,now,'backup','hash')
            report=audit(new,Path(temp),now)
            self.assertEqual(report['quality'],'partial');self.assertFalse(report['failures'])
            self.assertEqual(len(report['unverified_index_metrics']),2)
            self.assertTrue(report['suitable_for_automated_research'])
            self.assertFalse(new['overview']['markets'][0]['major_index']['stale'])

if __name__=='__main__':unittest.main()
