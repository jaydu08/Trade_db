import subprocess
import gzip
import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from unittest.mock import patch
from contextlib import ExitStack

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
import agent_equity_context as ctx
from modules.monitor.forward_book import freeze
from modules.monitor.slow_trend import rank
import generate_agent_period_snapshot as period
import generate_agent_snapshot as daily
import publish_agent_snapshot as pub

NOW=datetime.fromisoformat('2026-12-27T17:30:00+08:00')


class TestEquityContext(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.out=self.root/'agent/v1'
        self.folder=self.root/'data/slow_trend'
        self.folder.mkdir(parents=True)
        with sqlite3.connect(self.root/'data/ledger.db') as db:
            db.executescript("""
              CREATE TABLE trenddailybar(id INTEGER PRIMARY KEY,date,market,symbol,name,close,amount,source,catalyst_tags,updated_at);
              CREATE TABLE trendseedpool(date,market,symbol,created_at);
              INSERT INTO trenddailybar VALUES(1,'2026-12-24','HK','00333','Later',100,200,'heatmap','','2026-12-27 10:10:00');
              INSERT INTO trenddailybar VALUES(2,'2026-12-23','HK','00333','Later',90,200,'heatmap','','2026-12-26 08:10:00');
            """)
        self.parent=dict(archive_date=str(NOW.date()),generated_at=NOW.isoformat(),snapshot_id='example',
                         session_date={'HK':'2026-12-24','US':'2026-12-24','CN':'2026-12-25'},
                         trend_selected=[],research_focus=dict(items=[dict(market='HK',symbol='333',cost='SECRET')]))
        data=dict(market='HK',session_date='2026-12-24',counts=dict(pool=60,quotes=60,sampled=60),rows=[])
        for i in range(60):
            r=dict(symbol=str(1000+i).zfill(5),name='test',sector='工业' if i<6 else '能源' if i<10 else '金融',
                   sector_source='iShares MCHI',sector_asof='2026-12-23',amount=100,cap=4000,
                   prices=[10*(1+(i+10)/8000)**j for j in range(60)],volume=[1000+i]*60,
                   note='SECRET',cost=123456)
            if i<6:
                r['prices'][-1]=r['prices'][-2]*(1+[.1,.05,.04,.02,-.01,-.03][i])
            data['rows'].append(r)
        from modules.monitor import adjustment_sources as factors, adjusted_ranking
        end=date.fromisoformat(data['session_date'])
        factors._save(self.root,'HK',end,{r['symbol']:dict(market='HK',symbol=r['symbol'],
             session_date=str(end),source=factors.SOURCES['HK'],checked_at='2026-12-24T17:30:00+08:00',
             factors=[['2026-01-06',1,0]]) for r in data['rows']})
        adjusted_ranking.prepare(self.root,data,end)
        capture=[]
        board=rank(data,lambda *_:{},capture)
        board['generated_at']='2026-12-24T18:00:00+08:00'
        freeze(self.folder,data,board,capture)
        self.board=board

    def test_full_pool_including_declines_and_ties(self):
        report=ctx.build(self.root,self.parent,1)
        self.assertNotIn('SECRET',ctx.encode(report).decode())
        v=report['markets']['HK']
        self.assertEqual((v['valid'],v['baseline_date']),(60,'2026-12-23'))
        self.assertEqual(v['sector_statistics']['工业'],dict(count=6,up=4,down=2,median_pct=3,resonance=True))
        self.assertEqual(v['sector_resonance'][0]['name'],'工业')
        self.assertEqual(v['by_symbol']['01005']['sector_excess_pp'],-7)
        self.assertEqual(v['by_symbol']['01005']['peer_count'],5)
        self.assertEqual(v['by_symbol']['01005']['sector_percentile'],0)
        self.assertFalse(report['methodology']['peer_includes_self'])
        self.assertEqual(v['by_symbol']['01006']['missing_reason'],'insufficient_peers')
        self.assertIsNone(v['by_symbol']['01006']['sector_excess_pp'])
        self.assertIsNone(v['by_symbol']['00333']['return_pct'])
        self.assertEqual([r['symbol'] for r in v['slow_trend']['steady']],
                         [r['symbol'] for r in self.board['items']])
        self.assertEqual(report['markets']['US']['quality'],'missing')

    def test_v5_fields_and_tracking_scope(self):
        path=next(self.folder.rglob('*.gz'))
        with gzip.open(path,'rt') as f:
            book=json.load(f)
        book['data'].update(signals=[dict(symbol='01007',price=12,tags=['趋势回调','SECRET'],account='SECRET')],
            classifications={'01007':dict(profile_hints=['光模块'],note='SECRET')},
            tracking=dict(prior_sessions=['2026-12-23'],by_symbol={'01007':dict(last_signal_date='2026-12-23',
                last_tags=['趋势回调'],signal_sessions=1,since_last_signal_pct=10,cost='SECRET')}))
        with gzip.open(path,'wt') as f:
            json.dump(book,f)
        for days in (1,7,30):
            report=ctx.build(self.root,self.parent,days)
            self.assertNotIn('SECRET',ctx.encode(report).decode())
            hk=report['markets']['HK']
            self.assertEqual(hk['signals'][0]['tags'],['趋势回调'])
            self.assertIn('jump',hk['slow_trend'])
            self.assertIn('ex_best_pct',hk['slow_trend']['steady'][0])
            self.assertEqual(hk['rotation']['baseline_date'],hk['baseline_date'])
            self.assertEqual(hk['by_symbol']['01007']['business_context']['profile_hints'],['光模块'])
            self.assertEqual(hk['signal_history']['by_symbol']['01007']['signal_sessions'],1)

    def test_no_lookahead_or_later_board(self):
        before=dict(self.parent,generated_at='2026-12-24T13:00:00+08:00')
        self.assertEqual(ctx.build(self.root,before,1)['markets']['HK']['quality'],'missing')
        stale=dict(self.parent,session_date={'HK':'2026-12-23'})
        self.assertIsNone(ctx.build(self.root,stale,7)['markets']['HK']['slow_trend'])
        self.assertEqual(ctx.endpoint('HK',datetime.fromisoformat('2026-12-31T09:30:00+08:00')),date(2026,12,30))
        self.assertEqual(ctx.endpoint('US',NOW),date(2026,12,24))

    def test_invalid_sector_asof(self):
        path=next(self.folder.rglob('*.gz'))
        with gzip.open(path,'rt') as f:
            book=json.load(f)
        book['data']['rows'][0]['sector_asof']='2026-12-25'
        with gzip.open(path,'wt') as f:
            json.dump(book,f)
        r=ctx.build(self.root,self.parent,7)['markets']['HK']
        self.assertEqual(r['missing_reason'],'sector_classification_out_of_window')

    def test_report_join_and_mismatch(self):
        self.parent['market_anomalies']=dict(stocks_down=[dict(market='HK',symbol='1005',session_date='2026-12-24',change_pct=-3)])
        v=ctx.build(self.root,self.parent,1)['markets']['HK']
        self.assertEqual(v['by_symbol']['01005']['report_match'],'aligned')
        self.parent['markets']=dict(equities_and_commodities=[dict(market='HK',symbol='01005',session_date='2026-12-24',
                                                                    baseline_date='2026-12-16',return_pct=-3)])
        v=ctx.build(self.root,self.parent,7)['markets']['HK']
        self.assertEqual(v['by_symbol']['01005']['report_match'],'different_baseline')

    def test_immutable_pair_and_periods(self):
        for n in [7,30]:
            snap=dict(self.parent,period=ctx.PERIODS[n])
            with patch.object(period,'build',return_value=snap):
                result,size=period.generate(self.root,self.root/'crypto',self.out,n,NOW)
            self.assertLess(size,period.MAX_BYTES)
            p=self.root/result['equity_context']['path']
            b=p.read_bytes()
            self.assertEqual(json.loads(b)['parent_snapshot_id'],'example')
            self.assertEqual(json.loads(b)['markets']['HK']['baseline_date'],'2026-12-17' if n==7 else '2026-11-24')
            with patch.object(ctx,'build',side_effect=AssertionError('must not recompute')):
                self.assertEqual(period.generate(self.root,self.root/'crypto',self.out,n,NOW)[0],result)
            p.write_bytes(b+b' ')
            with self.assertRaises(ValueError):
                period.generate(self.root,self.root/'crypto',self.out,n,NOW)

    def test_budget_preserves_rank_and_exclusions(self):
        rows=[dict(symbol=str(i),reason='x'*1000) for i in range(10)]
        parent=dict(self.parent,period='weekly',source_health=[dict(domain='stocks_HK',excluded_candidates=rows)],
                    markets={'equities_and_commodities':[{'market':'CF','symbol':'CL'}]})
        packed=ctx.pack(self.root,self.out,parent,7,9000)
        snap=json.loads(packed)
        ref=snap['equity_context']
        self.assertLess(len(packed),9000)
        self.assertEqual(parent['markets'],snap['markets'])
        self.assertEqual(len(snap['source_health'][0]['excluded_candidates']),3)
        data=(self.root/ref['path']).read_bytes()
        self.assertEqual(json.loads(data)['excluded_samples']['stocks_HK'],rows)
        ctx.validate_link(snap,7,data)
        with self.assertRaises(ValueError):
            ctx.validate_link(dict(snap,snapshot_id='other'),7,data)

    def test_daily_archive_and_preview_are_separate(self):
        p=dict(self.parent,overview=dict(markets=[],macro=[1]))
        with patch.object(daily,'build_snapshot',return_value=p),patch('agent_snapshot_health.write_health'):
            snap,size=daily.generate(self.root,self.root/'crypto',self.out,NOW)
        self.assertEqual((self.out/'latest.json').read_bytes(),(self.out/'history/2026-12-27.json').read_bytes())
        path='agent/v1/equity_context/history/2026-12-27.json'
        self.assertEqual(ctx.linked_paths(self.out,snap,1),{path})
        self.assertEqual(json.loads((self.root/path).read_text())['period'],'daily')
        self.assertEqual(ctx.linked_paths(self.out,{'snapshot_id':'legacy'},1),set())

    def test_first_push_failure_keeps_main_and_detail_together(self):
        (self.root/'data/daily_catalysts').mkdir()
        repo=self.root/'public'
        remote=self.root/'remote.git'
        subprocess.run(['git','init','--bare',str(remote)],check=True,capture_output=True)
        subprocess.run(['git','init','-b','agent-data',str(repo)],check=True,capture_output=True)
        git=pub.git
        git(repo,'config','user.name','test')
        git(repo,'config','user.email','test@localhost')
        git(repo,'commit','--allow-empty','-m','initial')
        git(repo,'remote','add','origin',str(remote))
        git(repo,'push','-u','origin','agent-data')
        clock=datetime.fromisoformat('2026-12-25T19:12:00+08:00')
        payload=dict(self.parent,overview=dict(markets=[],macro=[1]),anomalies={},market_anomalies=dict(coverage=[]),
                     archive_date='2026-12-25',generated_at=clock.isoformat(),source_health=[])
        class Clock:
            @staticmethod
            def now(tz):
                return clock
        failures=[]
        def flaky(repo,*args):
            if args[0]=='push' and not failures:
                failures.append('timeout')
                raise subprocess.CalledProcessError(128,['git'])
            return git(repo,*args)
        with ExitStack() as stack:
            for name in ('collect_market_context','scan_agent_market','collect_commodities','prepare_quant',
                         'write_focus','write_extensions'):
                stack.enter_context(patch.object(pub,name,return_value=None))
            stack.enter_context(patch.object(pub,'datetime',Clock))
            stack.enter_context(patch.object(pub,'git',side_effect=flaky))
            stack.enter_context(patch.object(daily,'build_snapshot',return_value=payload))
            stack.enter_context(patch.object(daily,'ensure_daily_ready'))
            stack.enter_context(patch('agent_snapshot_health.audit',return_value={'failures':[]}))
            stack.enter_context(patch('modules.quant.export.write',return_value=set()))
            with self.assertRaises(subprocess.CalledProcessError):
                pub.publish(self.root,self.root/'crypto',repo,daily_only=True)
            first=git(repo,'rev-parse','HEAD')
            self.assertNotEqual(first,git(repo,'rev-parse','origin/agent-data'))
            stack.enter_context(patch.object(ctx,'build',side_effect=AssertionError('immutable retry')))
            pub.publish(self.root,self.root/'crypto',repo,daily_only=True)
            self.assertEqual(git(repo,'rev-parse','origin/agent-data'),first)
            parent=json.loads(git(repo,'show','origin/agent-data:agent/v1/history/2026-12-25.json'))
            link=parent['equity_context']['path']
            self.assertEqual(link,'agent/v1/equity_context/history/2026-12-25.json')
            detail=json.loads(git(repo,'show','origin/agent-data:'+link))
            self.assertEqual(detail['parent_snapshot_id'],'example')
            events=detail['stock_events']['path']
            self.assertEqual(events,'agent/v1/stock_events/history/2026-12-25.json')
            self.assertEqual(json.loads(git(repo,'show','origin/agent-data:'+events))['parent_snapshot_id'],'example')
            with self.assertRaises(ValueError):
                pub.verify_remote(repo,{'agent/v1/history/2026-12-25.json',link},'2026-12-25')
            with self.assertRaises(ValueError):
                pub.verify_remote(repo,{'agent/v1/history/2026-12-25.json'},'2026-12-25')

    def test_extension_budget_and_missing_data(self):
        snap=dict(self.parent,period='monthly',market_extensions={'schema_version':'1.0','rows':['stock']*5000})
        bounded=json.loads(ctx.pack(self.root,self.out,snap,30,6000))
        path=self.root/bounded['equity_context']['path']
        self.assertEqual(json.loads(path.read_text())['market_extensions'],snap['market_extensions'])
        ctx.validate_link(bounded,30,path.read_bytes())
        self.assertEqual(bounded['equity_context']['markets']['US']['quality'],'missing')

    def test_week_and_month_committed_together_on_shared_schedule(self):
        repo=self.root/'both'
        remote=self.root/'both.git'
        subprocess.run(['git','init','--bare',str(remote)],check=True,capture_output=True)
        subprocess.run(['git','init','-b','agent-data',str(repo)],check=True,capture_output=True)
        git=pub.git
        git(repo,'config','user.name','test')
        git(repo,'config','user.email','test@localhost')
        git(repo,'commit','--allow-empty','-m','initial')
        git(repo,'remote','add','origin',str(remote))
        git(repo,'push','-u','origin','agent-data')
        clock=datetime.fromisoformat('2027-01-31T09:30:00+08:00')
        class Clock:
            @staticmethod
            def now(tz):
                return clock
        def synthetic(_root,_db,days,now,scores):
            return dict(self.parent,period=ctx.PERIODS[days],snapshot_id='example-'+str(days),
                        archive_date=str(now.date()),generated_at=now.isoformat())
        with ExitStack() as stack:
            for name in ('collect_commodities','prepare_quant','write_focus','write_extensions'):
                stack.enter_context(patch.object(pub,name,return_value=None))
            stack.enter_context(patch.object(pub,'datetime',Clock))
            stack.enter_context(patch.object(period,'build',side_effect=synthetic))
            stack.enter_context(patch('collect_agent_us_closes.collect'))
            stack.enter_context(patch('modules.quant.export.write',return_value=set()))
            pub.publish(self.root,self.root/'crypto',repo,period_only=True)
            commit=git(repo,'rev-parse','origin/agent-data')
            for n in (7,30):
                folder=ctx.FOLDERS[n]
                snap=json.loads(git(repo,'show',commit+':agent/v1/'+folder+'/2027-01-31.json'))
                path=snap['equity_context']['path']
                self.assertEqual(path,'agent/v1/equity_context/'+folder+'/2027-01-31.json')
                detail=json.loads(git(repo,'show',commit+':'+path))
                self.assertEqual(detail['parent_snapshot_id'],'example-'+str(n))
                self.assertEqual(detail['quality'],'missing')
            self.assertFalse((repo/'agent/v1/history').exists())
