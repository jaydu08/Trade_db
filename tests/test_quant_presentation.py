import copy,io,json,sys,tempfile,unittest
from pathlib import Path
from datetime import datetime,timezone,timedelta
from unittest.mock import patch
import pandas as pd
import requests
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from modules.quant.presentation import build,signal_view
from modules.quant.runtime import atomic
from modules.quant.sources import qvix
from modules.quant import refresh


def market(code='CYB',**changes):
    m=dict(market=code,price=110.,session_date='2026-11-30',quality='ok',iv_quality='stale',iv_last_session='2026-11-18',
           features=dict(close=110.,ma_20=100.,ma_200=150.,ret_20=.03,rv_20=60.,rv_percentile_1y=.98,rsi_14=53.),iv_source={})
    m.update(changes);return m


class PresentationTests(unittest.TestCase):
    def test_paused_iv_does_not_replace_fresh_rv_or_claim_old_iv_current(self):
        data=dict(markets=[market()],signals=[]);old=copy.deepcopy(data)
        v=build(data);r=v['markets'][0]
        self.assertEqual(r['state'],'短线反弹');self.assertEqual(r['volatility']['source'],'RV')
        self.assertEqual(r['volatility']['value'],60);self.assertEqual(v['price_ready'],1)
        self.assertEqual(v['issues'][0]['asof'],'2026-11-18');self.assertFalse(v['refresh_recommended']);self.assertEqual(data,old)

    def test_known_false_necessary_condition_explained_without_changing_record(self):
        r=dict(market='CYB',signal_id='IV90_DOWN',state=None,new_event=None,quality='stale',thresholds=[dict(metric='ret_20',value=.03,operator='<',threshold=0),dict(metric='iv',value=None,operator='>=',threshold=40)])
        shown=signal_view(r,True)
        self.assertIs(shown['state'],False);self.assertIsNone(shown['recorded_state']);self.assertTrue(shown['partial_inputs'])
        self.assertFalse(shown['new_event']);self.assertIsNone(r['state']);self.assertIn('未下跌',shown['explanation'])
        self.assertIsNone(signal_view(r,False)['state'])

    def test_missing_necessary_condition_is_not_presented_as_false_without_evidence(self):
        r=dict(market='SPX',signal_id='IV90_DOWN',state=None,thresholds=[dict(metric='ret_20',value=-.03,operator='<',threshold=0)])
        self.assertIsNone(signal_view(r,True)['state'])

    def test_pressure_is_amber_semantic_and_multiple_rules_count_one_market(self):
        m=market('NDX',iv_quality='ok');m['features'].update(close=90.,ret_20=-.1,iv=35.,iv_percentile_1y=.98)
        rows=[dict(market='NDX',signal_id=name,state=True,new_event=False) for name in ('IV90_DOWN','RV90_DOWN')]
        v=build(dict(markets=[m],signals=rows));self.assertEqual(v['pressure_count'],1)
        self.assertEqual(v['markets'][0]['tone'],'pressure');self.assertEqual(v['markets'][0]['volatility']['source'],'VXN')
        self.assertFalse(v['new_events'])

    def test_sox_and_hstech_use_own_rv_even_if_reference_iv_available(self):
        ms=[market(c,iv_quality='ok') for c in ('SOX','HSTECH')]
        v=build(dict(markets=ms,signals=[]));self.assertTrue(all(r['volatility']['source']=='RV' for r in v['markets']))

    def test_high_rv_pressure_does_not_display_normal_iv_as_its_explanation(self):
        m=market('HSI',iv_quality='ok');m['features'].update(iv=20.,iv_percentile_1y=.5,ret_20=-.1)
        v=build(dict(markets=[m],signals=[dict(market='HSI',signal_id='RV90_DOWN',state=True)]))
        self.assertEqual(v['markets'][0]['volatility']['source'],'RV')
        self.assertIn('压力来自自身RV',v['markets'][0]['volatility']['note'])

    def test_oversold_is_not_called_reversal(self):
        m=market('BTC',iv_quality='ok');m['price']=90.;m['features'].update(close=90.,rsi_14=25.,ret_20=-.2)
        v=build(dict(markets=[m],signals=[]));self.assertEqual(v['markets'][0]['state'],'下跌超卖')
        self.assertIn('尚未确认修复',next(r['text'] for r in v['briefs'] if r['group']=='加密'))

    def test_forward_evaluations_group_by_event_not_horizon(self):
        evaluations=[dict(event_id=str(i),horizon=h) for i in range(9) for h in (21,63,126)]
        v=build(dict(markets=[],signals=[],forward=dict(evaluations=evaluations,completed_evaluations=0)))
        self.assertEqual(v['forward_event_count'],9);self.assertEqual(v['forward_completed'],0)

    def test_collector_stale_requires_refresh_and_never_shows_old_pressure_valid(self):
        v=build(dict(markets=[market()],signals=[],collector_stale=True))
        self.assertEqual(v['markets'][0]['state'],'价格待更新');self.assertIsNone(v['markets'][0]['volatility']['value']);self.assertTrue(v['refresh_recommended'])


class QvixRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.columns=['date']+[str(i) for i in range(1,75)]
        path=self.root/'research_input/raw/qvix.txt';path.parent.mkdir(parents=True);pd.DataFrame(columns=self.columns).to_csv(path,index=False,encoding='gbk')
        self.store=type('Store',(),dict(root=self.root))();self.now=datetime.fromisoformat('2026-12-01T11:00:00+08:00')

    def response(self,columns=None):
        a=[None]*75;b=[None]*75;a[0]='2026/11/18';b[0]='2026/11/19';a[12]=20.46;a[74]=49.3
        text=pd.DataFrame([a,b],columns=columns or self.columns).to_csv(index=False)
        return type('Response',(),dict(content=text.encode('gbk')))()

    def test_documented_public_http_fallback_drops_empty_tail(self):
        with patch('modules.quant.sources.response',side_effect=[requests.exceptions.SSLError('TLS handshake'),(self.response(),{})]) as get:
            result=qvix(self.store,self.now)
        self.assertTrue(get.call_args.args[2].startswith('http://1.optbbs.com/'))
        for m in ('CSI300','CYB'):
            rows,meta=result[m];self.assertEqual(max(rows),'2026-11-18');self.assertNotIn('2026-11-19',rows)
            self.assertEqual(meta['latest_file_session'],'2026-11-19');self.assertEqual(meta['latest_valid_session'],'2026-11-18')
        self.assertEqual(result['CYB'][0]['2026-11-18']['value'],49.3)

    def test_column_identity_change_rejected(self):
        changed=list(self.columns);changed[12]='wrong-index'
        with patch('modules.quant.sources.response',return_value=(self.response(changed),{})):
            with self.assertRaisesRegex(ValueError,'column identity'):qvix(self.store,self.now)


class RefreshTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
        self.now=datetime(2026,12,1,3,tzinfo=timezone.utc);atomic(self.root/'data/quant/latest.json',dict(snapshot_id='old'))

    def test_shared_requests_coalesce_and_completion_has_cooldown(self):
        jobs=[];first=refresh.request(self.root,self.now,start=jobs.append)
        second=refresh.request(self.root,self.now,start=jobs.append)
        self.assertEqual(len(jobs),1);self.assertEqual(first,second)
        with patch.object(refresh,'run',return_value=dict(snapshot_id='new',quality='partial')):jobs[0]()
        self.assertEqual(refresh.status(self.root,self.now)['status'],'completed')
        self.assertEqual(refresh.request(self.root,self.now+timedelta(seconds=30),start=jobs.append)['status'],'cooldown')
        self.assertEqual(len(jobs),1)

    def test_scheduler_already_running_is_not_claimed_success(self):
        jobs=[];refresh.request(self.root,self.now,start=jobs.append)
        with patch.object(refresh,'run',return_value=dict(snapshot_id='old')):jobs[0]()
        self.assertEqual(refresh.status(self.root,self.now)['status'],'busy')
        atomic(self.root/'data/quant/latest.json',dict(snapshot_id='scheduled-new',quality='partial'))
        self.assertEqual(refresh.status(self.root,self.now)['status'],'completed')

    def test_failure_and_timeout_are_explicit(self):
        jobs=[];refresh.request(self.root,self.now,start=jobs.append)
        self.assertEqual(refresh.status(self.root,self.now+timedelta(seconds=301))['status'],'failed')
        with patch.object(refresh,'run',side_effect=RuntimeError('private internal detail')):jobs[0]()
        s=refresh.status(self.root,self.now);self.assertEqual(s['status'],'failed');self.assertNotIn('private internal detail',json.dumps(s))


if __name__=='__main__':unittest.main()
