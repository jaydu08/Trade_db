import copy,json,sys,tempfile,unittest
from pathlib import Path
from datetime import datetime,timedelta,timezone
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from modules.quant.participation import relative,breadth,turnover,crypto_metrics,describe,enrich
from modules.quant.store import Store
from modules.quant.runtime import atomic
from modules.quant.export import summary,snapshot

class ParticipationTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.root=Path(self.tmp.name)
        self.now=datetime(2026,12,1,10,tzinfo=timezone.utc)
    def test_relative_ratio_not_percentage_point_subtraction_and_no_calendar_compression(self):
        days=[str((datetime(2026,11,1)+timedelta(days=i)).date()) for i in range(21)]
        a={d:dict(close=100+i*.5) for i,d in enumerate(days)};b={d:dict(close=100+i*.25) for i,d in enumerate(days)}
        r=relative(a,b,days[-1],'benchmark')
        self.assertAlmostEqual(r['value'],(1.1/1.05-1)*100);self.assertEqual(r['start'],days[0])
        del b[days[10]];self.assertIsNone(relative(a,b,days[-1],'b')['value'])
        self.assertIsNone(relative(a,b,'2026-11-22','b')['value'])
    def saved_breadth(self,**changes):
        r=dict(quality='partial',stale=False,session_date='2026-11-30',advancing=600,declining=300,unchanged=100,
               covered_count=1000,collected_at='2026-11-30T10:00:00+00:00',coverage_scope='provider catalog')
        r.update(changes);atomic(self.root/'data/agent_breadth/HK/2026-11-30.json',r)
    def test_breadth_same_session_partial_scope_and_future_or_incomplete_rejected(self):
        self.saved_breadth();r=breadth(self.root,'HK','2026-11-30',self.now)
        self.assertEqual(r['advancing_share'],.6);self.assertIn('not_index',r['scope'])
        self.assertEqual(breadth(self.root,'HK','2026-11-27',self.now)['quality'],'missing')
        for fields in [dict(collected_at='2026-12-02T00:00:00+00:00'),dict(collected_at='2026-11-30T05:00:00+00:00'),dict(stale=True),dict(covered_count=900),dict(advancing=-1)]:
            self.saved_breadth(**fields);self.assertIsNone(breadth(self.root,'HK','2026-11-30',self.now)['advancing_share'])
    def test_turnover_uses_prior_comparable_completed_dates_and_no_us_notional(self):
        rows=[]
        for i in range(16):
            d=str((datetime(2026,11,10)+timedelta(days=i)).date())
            rows.append(dict(market='CN',day=d,amount=100,quotes=5000,source='same',asof=d+'T10:00:00+00:00',unit='CNY'))
        rows.append(dict(market='CN',day='2026-11-30',amount=150,quotes=5000,source='same',asof='2026-11-30T10:00:00+00:00',unit='CNY'))
        atomic(self.root/'data/market_activity_stock.json',rows)
        self.assertEqual(turnover(self.root,'CN','2026-11-30',self.now)['ratio'],1.5)
        self.assertIsNone(turnover(self.root,'US','2026-11-30',self.now)['value'])
        rows[-1]['asof']='2026-11-30T04:00:00+00:00';atomic(self.root/'data/market_activity_stock.json',rows)
        self.assertIsNone(turnover(self.root,'CN','2026-11-30',self.now)['value'])
    def crypto_inputs(self):
        a=int(datetime(2026,11,30,tzinfo=timezone.utc).timestamp()*1000);b=a+86400000
        oi=[dict(symbol='BTCUSDT',timestamp=a,sumOpenInterest='100',sumOpenInterestValue='1000'),
            dict(symbol='BTCUSDT',timestamp=b,sumOpenInterest='110',sumOpenInterestValue='900')]
        funding=[dict(symbol='BTCUSDT',fundingTime=a+i*3600000,fundingRate='.0001') for i in [0,8,16]]
        klines=[[a-i*86400000,1,1,1,1,1,a-(i-1)*86400000-1,200 if i==0 else 100] for i in range(21)]
        return oi,funding,klines
    def test_quantity_oi_distinguished_from_notional_and_complete_daily_volumes(self):
        r=crypto_metrics('BTC','2026-11-30',*self.crypto_inputs(),self.now)
        self.assertEqual(r['quality'],'ok');self.assertAlmostEqual(r['oi_change_24h'],.1)
        self.assertAlmostEqual(r['oi_notional_change_24h'],-.1);self.assertAlmostEqual(r['funding_24h'],.0003)
        self.assertEqual(r['spot_volume_ratio'],2);self.assertEqual(r['oi_quantity_unit'],'BTC')
        self.assertIn('持仓扩张',describe(dict(crypto=r))['text']);self.assertNotIn('多头',describe(dict(crypto=r))['text'])
        oi,funding,klines=self.crypto_inputs();funding[1]['fundingTime']+=1
        self.assertEqual(crypto_metrics('BTC','2026-11-30',oi,funding,klines,self.now)['quality'],'ok')
    def test_missing_oi_boundary_and_duplicate_funding_and_volume_gap_stay_null(self):
        oi,funding,klines=self.crypto_inputs();oi.pop(0);funding.append(funding[0]);klines.pop(5)
        r=crypto_metrics('BTC','2026-11-30',oi,funding,klines,self.now)
        for key in ['oi_change_24h','funding_24h','spot_volume_ratio']:self.assertIsNone(r[key])
        self.assertEqual(r['quality'],'partial');self.assertEqual(len(r['missing_reasons']),3)
    def test_unfinished_utc_day_not_accepted(self):
        with self.assertRaises(ValueError):crypto_metrics('BTC','2026-12-01',*self.crypto_inputs(),self.now)
    def test_context_never_rewrites_existing_signals_and_bad_benchmark_not_relative(self):
        s=Store(self.root);self.addCleanup(s.db.close)
        d=dict(markets=[dict(market='CYB',session_date='2026-11-30',quality='ok'),dict(market='CSI300',session_date='2026-11-30',quality='stale')],signals=[dict(state=True,signal_id='x')])
        previous=copy.deepcopy(d['signals']);enrich(s,d,self.root,self.now)
        self.assertEqual(d['signals'],previous);self.assertEqual(d['markets'][0]['participation']['relative_strength']['quality'],'stale')
    def test_sp500_equal_weight_proxy_not_presented_as_tech_or_semiconductor_breadth(self):
        s=Store(self.root);self.addCleanup(s.db.close)
        d=dict(markets=[dict(market=c,session_date='2026-11-30',quality='ok') for c in ['SPX','NDX','SOX']],signals=[])
        enrich(s,d,self.root,self.now)
        self.assertIn('equal_weight_proxy',d['markets'][0]['participation'])
        self.assertNotIn('equal_weight_proxy',d['markets'][1]['participation']);self.assertNotIn('equal_weight_proxy',d['markets'][2]['participation'])
    def test_exports_preserve_context_for_all_periods_and_invalidate_stale_claims(self):
        context=dict(session_date='2026-11-30',relative_strength=dict(quality='ok',value=1,benchmark='BTC'),crypto=dict(quality='ok',oi_change_24h=.1,funding_24h=.0003,spot_volume_ratio=2))
        p=dict(snapshot_id='x',generated_at=self.now.isoformat(),markets=[dict(market='ETH',quality='ok',session_date='2026-11-30',participation=context)],signals=[])
        atomic(self.root/'data/quant/latest.json',p)
        for days in [None,7,30]:
            self.assertEqual(summary(self.root,self.now,days)['markets'][0]['participation'],context)
            self.assertEqual(summary(self.root,self.now,days,compact=True)['market_sessions']['ETH']['participation'],context)
        p['generated_at']='2026-11-29T00:00:00+00:00';atomic(self.root/'data/quant/latest.json',p)
        r=snapshot(self.root,self.now)['markets'][0]['participation'];self.assertIsNone(r['crypto']['oi_change_24h']);self.assertIsNone(r['relative_strength']['value'])

if __name__=='__main__':unittest.main()
