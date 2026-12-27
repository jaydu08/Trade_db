import gzip
import json
import random
import sqlite3
import tempfile
import unittest
from pathlib import Path
from datetime import date
from statistics import median

from modules.monitor.equity_signals import robust_path, leave_out, residual, scan, recent
from modules.monitor.research_themes import enrich_clues
from modules.monitor.slow_trend import shortlist, rank, VERSION, features


def sample():
    return dict(market='HK',session_date='2026-12-24',counts=dict(pool=60,quotes=60,sampled=60),
                rows=[dict(symbol=str(1000+i).zfill(5),name='Test',sector='a',amount=100,cap=4000,
                           prices=[10*(1+(i+10)/12000)**j for j in range(60)],
                           volume=[1000+i]*60) for i in range(60)])


class TestStrategy(unittest.TestCase):
    def test_smooth_and_legacy(self):
        data=sample()
        target=data['rows'][-1]
        target['cap']=300
        target['prices']=[100*1.009**min(44,n)*1.005**max(0,n-44) for n in range(60)]
        rank(data,lambda *_:{})
        self.assertNotIn(target['symbol'],data['legacy'])
        new={r['symbol']:r for r in shortlist(data)}
        self.assertEqual(new[target['symbol']]['profile'],'steady')
        self.assertLess(new[target['symbol']]['return_20d'],10)
        self.assertAlmostEqual(new[target['symbol']]['positive_weeks'],4)
        self.assertTrue(all(r['return_20d']>0 and r['return_60d']>0 for r in new.values()))

    def test_jump_group(self):
        data=sample()
        target=data['rows'][-1]
        target['prices']=[100*1.002**n*(1.15 if n>=54 else 1) for n in range(60)]
        board=rank(data,lambda *_:{})
        self.assertIn(target['symbol'],[r['symbol'] for r in board['jump']])
        self.assertNotIn(target['symbol'],[r['symbol'] for r in board['items']])
        path=robust_path([100]*19+[120,120.7],0)
        self.assertAlmostEqual(path['ex_best_pct'],100*(120.7/120-1))

    def test_outside_slow_screen(self):
        data=sample()
        a=data['rows'][0]
        a['volume']=[3000]*55+[7000]*5
        a['prices']=[100]*55+[101,102,103,104,105]
        b=data['rows'][-1]
        b['prices']=[100*1.009**i for i in range(55)]+[157,156,154,153,151]
        b['volume']=[3000]*55+[1500]*5
        hits={r['symbol']:r for r in scan(data,features(data))}
        self.assertIn('趋势启动',hits[a['symbol']]['tags'])
        self.assertIn('趋势回调',hits[b['symbol']]['tags'])
        self.assertNotIn(b['symbol'],[r['symbol'] for r in shortlist(data)])
        self.assertIsNone(hits[b['symbol']]['residual_z'])

    def test_residual_and_leave_one_out(self):
        rng=random.Random(7)
        x=[rng.gauss(0,.02) for _ in range(59)]
        y=[rng.gauss(0,.03) for _ in range(59)]
        r=[.6*a+.9*b+rng.gauss(0,.005) for a,b in zip(x,y)]
        self.assertIsNone(residual(r,x,x))
        base=residual(r,x,y)
        self.assertGreater(residual(r[:-5]+[i+.02 for i in r[-5:]],x,y),base+3)
        for values in ([1,2,3,4],[1,1,2,3,4],[2,2,3,3,7,8]):
            for i,v in enumerate(values):
                self.assertEqual(leave_out(values,v),median(values[:i]+values[i+1:]))

    def test_hints_do_not_change_sector_or_use_future(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)/'slow_trend'
            with sqlite3.connect(Path(tmp)/'meta.db') as db:
                db.executescript("""
                    CREATE TABLE asset(symbol,market,name,asset_type);
                    CREATE TABLE asset_profile(symbol,updated_at,main_business,company_profile);
                    INSERT INTO asset VALUES ('105.NVDA','US','Name','STOCK'),('105.ABC','US','Name','STOCK');
                    INSERT INTO asset_profile VALUES ('105.NVDA','2026-02-22','图形处理器','加速计算'),
                                                     ('105.ABC','2026-12-29','光模块','');
                """)
            data=dict(market='US',sector_map={'MSTR':['信息技术','iShares ITOT','2026-12-24']})
            enrich_clues(folder,data,date(2026,12,24))
            self.assertNotIn('ABC',data['classifications'])
            self.assertIn('芯片设计',data['classifications']['NVDA']['profile_hints'])
            self.assertEqual(data['classifications']['MSTR']['reference_asset'],'BTC')
            self.assertEqual(data['sector_map']['MSTR'][0],'信息技术')

    def test_history_excludes_today(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp)
            directory=folder/'research/HK'
            directory.mkdir(parents=True)
            data=sample()
            for day in ['2026-12-23','2026-12-24']:
                with gzip.open(directory/f'{day}.{VERSION}.json.gz','wt') as fp:
                    json.dump(dict(version=VERSION,data=dict(session_date=day,market='HK',
                        signals=[dict(symbol='01000',tags=['独立走强'],price=10)])),fp)
            result=recent(folder,data)
            self.assertEqual(result['prior_sessions'],['2026-12-23'])
            self.assertEqual(result['by_symbol']['01000']['signal_sessions'],1)
