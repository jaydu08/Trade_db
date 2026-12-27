"""Offline size regressions. Padding models variable public text, never market data."""
import json
import sys
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
import agent_equity_context as ctx
import generate_agent_period_snapshot as period


class TestEquityBudget(unittest.TestCase):
    def setUp(self):
        directory=tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root=Path(directory.name)
        self.output=self.root/'agent/v1'

    def pack(self,parent,detail,limit=period.MAX_BYTES):
        with patch.object(ctx,'build',return_value=deepcopy(detail)):
            return ctx.pack(self.root,self.output,parent,detail['window_days'],limit)

    def fixture(self,days=30,size=298234):
        stamp='2026-12-27T09:30:00+08:00'
        sessions=dict(CN='2026-12-25',HK='2026-12-24',US='2026-12-24')
        common=dict(period=ctx.PERIODS[days],archive_date=stamp[:10],generated_at=stamp)
        detail=dict(**common,parent_snapshot_id='example',window_days=days,quality='partial',stale=False,
                    markets={m:dict(session_date=d,quality='partial',baseline_date='2026-11-24',
                        valid=15,classified=12,peer_comparable=10,sector_resonance=[dict(name='工业')],
                        by_symbol={'A':dict(sector_excess_pp=1.3)},peer_leaders=['A'],peer_laggards=[],
                        slow_trend=dict(steady=[dict(symbol='A')],jump=[],swing=[]),
                        signal_history=dict(by_symbol={'B':dict(last_tags=['趋势回调'])}))
                        for m,d in sessions.items()},padding='')
        detail['padding']='d'*(309797-len(ctx.encode(detail)))
        stocks=[dict(market=m,symbol=str(i),direction='up' if i%2 else 'down',rank=1+i//2,
                     return_pct=1 if i%2 else -1,industries=['工业'],amount_latest=123,
                     amount_source='archive',amount_change_basis=dict(early_dates=['2026-12-04']),
                     source_records=[dict(raw_symbol=str(i),price=10)])
                for m in (*sessions,'CF') for i in range(16)]
        health=[dict(domain='stocks_'+m,excluded_count=170,
                     excluded_candidates=[dict(symbol=str(i),exclusion_reason='诊断样本'*20) for i in range(10)])
                for m in sessions]
        extensions=dict(schema_version='1.0',snapshot_id='extension',generated_at=stamp,quality='partial',
                        stale=False,global_indices_and_etfs=[dict(symbol=str(i),name='指数'*65) for i in range(120)])
        parent=dict(**common,snapshot_id='example',session_date=sessions,source_health=health,
                    markets=dict(equities_and_commodities=stocks,crypto=[dict(symbol='BTC',direction='up')],
                                 global_assets=[dict(symbol='SOX')],macro_rates=[dict(symbol='DGS2')]),
                    quant_signals=dict(history_path='agent/v1/quant/period.json'),
                    research_focus=dict(items=[dict(market='US',symbol='A')]),market_extensions=extensions,padding='')
        # Measure the previous, fully inline format with its complete linked summary.
        inline=self.pack(parent,detail,1_000_000)
        parent['padding']='p'*(size-len(inline))
        self.assertEqual(len(self.pack(parent,detail,1_000_000)),size)
        return parent,detail

    def read(self,data,days):
        snapshot=json.loads(data)
        path=snapshot['equity_context']['path']
        self.assertEqual(ctx.linked_paths(self.output,snapshot,days),{path})
        raw=(self.root/path).read_bytes()
        self.assertLessEqual(len(raw),ctx.MAX_DETAIL)
        return snapshot,json.loads(raw)

    def test_proactive_monthly_split_and_overflowing_weekly_are_lossless(self):
        for days,size in ((30,298234),(7,335000)):
            with self.subTest(days=days):
                parent,detail=self.fixture(days,size)
                original=deepcopy(parent)
                data=self.pack(parent,detail)
                self.assertLessEqual(len(data),270000 if days==30 else 300000)
                snapshot,stored=self.read(data,days)
                self.assertEqual(parent,original)
                self.assertEqual(self.pack(parent,detail),data)
                self.assertEqual(set(snapshot.pop('equity_context')['markets']),set(ctx.VENUES))
                self.assertEqual(snapshot['market_extensions']['detail_in'],'equity_context.market_extensions')
                snapshot['market_extensions']=stored.pop('market_extensions')
                samples=stored.pop('excluded_samples')
                for h in snapshot['source_health']:
                    self.assertEqual(len(h['excluded_candidates']),3)
                    h['excluded_candidates']=samples[h['domain']]
                    self.assertEqual(h.pop('excluded_sample_size'),len(h['excluded_candidates']))
                    self.assertEqual(h.pop('full_sample_in'),'equity_context.excluded_samples.'+h['domain'])
                self.assertEqual(snapshot,original)
                self.assertEqual(stored,detail)

    def test_no_eviction_for_soft_target_or_daily(self):
        for days in (1,30):
            parent,detail=self.fixture(days)
            if days==30:
                detail['padding']+='d'*(ctx.MAX_DETAIL-len(ctx.encode(detail)))
            data=self.pack(parent,detail)
            snapshot,stored=self.read(data,days)
            self.assertEqual(len(data),298234)
            snapshot.pop('equity_context')
            self.assertEqual(snapshot,parent)
            self.assertEqual(stored,detail)

    def test_extension_alone_fits_when_both_would_overflow_detail(self):
        parent,detail=self.fixture(size=320000)
        combined=dict(detail,market_extensions=parent['market_extensions'])
        detail['padding']+='d'*(ctx.MAX_DETAIL-len(ctx.encode(combined)))
        data=self.pack(parent,detail)
        self.assertLessEqual(len(data),period.MAX_BYTES)
        snapshot,stored=self.read(data,30)
        self.assertEqual(stored.pop('market_extensions'),parent['market_extensions'])
        self.assertEqual(snapshot['source_health'],parent['source_health'])
        self.assertEqual(detail,stored)

    def test_broken_pointers_and_mismatched_headers_rejected(self):
        parent,detail=self.fixture()
        snapshot=json.loads(self.pack(parent,detail))
        raw=(self.root/snapshot['equity_context']['path']).read_bytes()
        for key in ('detail_in','snapshot_id','generated_at'):
            trial=deepcopy(snapshot)
            trial['market_extensions'][key]='other'
            with self.assertRaisesRegex(ValueError,'market extensions'):
                ctx.validate_link(trial,30,raw)
        for bad in ('wrong',None):
            trial=deepcopy(snapshot)
            trial['source_health'][0]['full_sample_in']=bad
            with self.assertRaisesRegex(ValueError,'excluded sample'):
                ctx.validate_link(trial,30,raw)
        trial=deepcopy(snapshot)
        trial['source_health'][0]['excluded_candidates'][0]['symbol']='other'
        with self.assertRaisesRegex(ValueError,'excluded sample'):
            ctx.validate_link(trial,30,raw)
        snapshot['equity_context']['markets']={}
        with self.assertRaisesRegex(ValueError,'summary mismatch'):
            ctx.validate_link(snapshot,30,raw)

    def test_impossible_budget_or_wrong_parent_fails_before_overwrite(self):
        parent,detail=self.fixture()
        with patch('generate_agent_snapshot.atomically_write') as write:
            with self.assertRaisesRegex(ValueError,'byte budget'):
                self.pack(parent,detail,100)
            with self.assertRaisesRegex(ValueError,'link mismatch'):
                self.pack(parent,dict(detail,parent_snapshot_id='other'))
            write.assert_not_called()
