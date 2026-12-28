from contextlib import closing
from datetime import date
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from modules.ingestion.listed_sectors import enrich, freeze_classifications
from modules.monitor.sector_rotation import sector_rotation


END = date(2026,12,24)
BASE = date(2026,12,17)
PRIOR = date(2026,12,10)


class FrozenClassifications(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)/'data'/'slow_trend'
        self.folder.mkdir(parents=True)

    def build(self, market, rows, sources=None):
        data = dict(market=market, session_date=str(END), rows=rows, counts={})
        with patch('modules.ingestion.listed_sectors.obtain',
                   side_effect=lambda folder,fund,end: (sources or {}).get(fund,{})):
            enrich(self.folder,data,END)
            freeze_classifications(self.folder,data,END)
        return data

    def test_catalogue_extends_outside_rows_and_rejects_ambiguity(self):
        data = self.build('HK',[dict(symbol='00700')],{
            'MCHI':dict(asof='2026-12-23',labels={'700':'通信服务','00123':'工业','00124':'金融'}),
            'EWH':dict(asof='2026-12-24',labels={'00123':'工业','00124':'能源'}),
            'IEMG':dict(asof='2026-12-25',labels={'00125':'工业'}),
        })
        self.assertEqual(data['sector_map'],{
            '00700':['通信服务','iShares MCHI','2026-12-23'],
            '00123':['工业','iShares EWH','2026-12-24']})
        self.assertEqual(data['rows'][0]['sector'],'通信服务')
        self.assertEqual(data['counts']['classified'],1)
        self.assertFalse(data['classifications'])
        self.assertEqual(len(data['rows']),1)

    def test_us_aliases_and_stale_labels(self):
        data = self.build('US',[],{'ITOT':dict(asof=str(END),labels={
            '105.BRK.B':'金融','BRK.A':'金融','105.ABC':'工业','ABC':'能源','DEF':'guess'})})
        self.assertEqual(set(data['sector_map']),{'BRK.A','BRK.B'})
        old = self.build('US',[],{'ITOT':dict(asof='2026-12-13',labels={'ABC':'工业'})})
        self.assertEqual(old['sector_map'],{})
        with self.assertRaises(ValueError):
            freeze_classifications(self.folder, old, BASE)

    def test_local_hierarchy_concepts_and_cutoff(self):
        with closing(sqlite3.connect(self.folder.parent/'meta.db')) as db:
            db.executescript("""
                CREATE TABLE asset(symbol,market,asset_type);
                CREATE TABLE industry(code,name,level,parent_code,classification);
                CREATE TABLE asset_industry_link(symbol,industry_code,is_primary,updated_at);
                CREATE TABLE concept(code,name,source);
                CREATE TABLE asset_concept_link(symbol,concept_code,is_primary,weight);
                INSERT INTO asset VALUES ('000001','CN','STOCK'), ('000002','CN','STOCK'),
                                ('000003','CN','STOCK'),('000004','CN','STOCK'),('510300','CN','ETF');
                INSERT INTO industry VALUES ('A','工业',1,NULL,'eastmoney'), ('B','机械',2,'A','eastmoney'),
                                            ('C','金融',1,NULL,'eastmoney');
                INSERT INTO asset_industry_link VALUES ('000001','B',1,'2026-12-01'),
                                ('000002','C',1,'2026-12-01'),('000003','A',1,'2026-12-25'),
                                ('000004','C',1,'2026-12-01'),('000004','A',1,'2026-12-01'),
                                ('510300','C',1,'2026-12-01');
                INSERT INTO concept VALUES ('1','机器人','eastmoney'), ('2','电机','tonghuashun'),
                                           ('3','传闻','custom');
                INSERT INTO asset_concept_link VALUES ('000001','1',0,1),('000001','2',1,1),
                                                      ('000001','3',1,1);
            """)
        data = self.build('CN',[dict(symbol='000002'),dict(symbol='000004',sector='工业')])
        self.assertEqual(data['sector_map'],{'000001':['工业','本地行业映射',None],
                                            '000002':['金融','本地行业映射',None]})
        self.assertIsNone(data['rows'][1]['sector'])
        row = data['classifications']['000001']
        self.assertEqual(row['subindustry'],'机械')
        self.assertEqual(row['themes'],['电机','机器人'])
        self.assertEqual(row['theme_sources']['电机'],'tonghuashun')

    def test_flat_bk_catalogue_keeps_legacy_code_and_only_infers_strict_subset(self):
        with closing(sqlite3.connect(self.folder.parent/'meta.db')) as db:
            db.executescript("""
                CREATE TABLE asset(symbol,market);
                CREATE TABLE industry(code,name,level,parent_code,classification);
                CREATE TABLE asset_industry_link(symbol,industry_code,is_primary);
                INSERT INTO asset VALUES ('000700','CN'),('000701','CN'),('000702','CN');
                INSERT INTO industry VALUES ('BK0481','汽车零部件',1,NULL,'eastmoney'),
                                            ('BK1211','汽车',1,NULL,'eastmoney'),
                                            ('BK1525','车身附件及饰件',1,NULL,'eastmoney'),
                                            ('BK1530','其他',1,NULL,'eastmoney');
                INSERT INTO asset_industry_link VALUES ('000700','BK1525',1),('000700','BK1211',1),
                              ('000700','BK0481',1),('000701','BK0481',1),('000701','BK1211',1),
                              ('000701','BK1530',1),('000702','BK1211',1),('000702','BK1530',1);
            """)
        data = self.build('CN',[dict(symbol='000700')])
        self.assertEqual(data['sector_map']['000700'][0],'汽车零部件')
        self.assertEqual(data['sector_map']['000701'][0],'汽车零部件')
        first = data['classifications']['000700']
        self.assertEqual(first['subindustry'],'车身附件及饰件')
        self.assertEqual(first['subindustry_source'],'东财行业成分严格子集')
        other = data['classifications']['000701']
        self.assertIsNone(other['subindustry'])
        self.assertEqual(other['industry_labels'],['汽车零部件','汽车','其他'])
        self.assertEqual(other['themes'],[])


def bars(before, now):
    return {PRIOR:(100/(1+before/100),), BASE:(100,), END:(100+now,)}


def sample(before, now):
    panel = {s:bars(p,q) for s,p,q in zip('ABCDE',before,now)}
    panel.update({s:bars(0,0) for s in 'FGHIJK'})
    sectors = {s:('工业' if s<'F' else '能源','iShares ITOT',str(END)) for s in panel}
    return panel,sectors


class SectorRotation(unittest.TestCase):
    def test_breakouts_exclude_ties_and_short_history(self):
        from modules.monitor.sector_rotation import sessions
        panel, sectors = sample([0]*5, [1, 0, -1, 3, 4])
        for sym, bars_ in panel.items():
            for d in sessions('US', END, 21):
                bars_.setdefault(d, (100,))
        del panel['F'][sessions('US', END, 21)[0]]
        result = sector_rotation('US', panel, sectors, {'A':'Alpha'}, END, 7)
        rows = {r['name']: r for r in result['groups']}
        self.assertEqual(rows['工业']['high20_breakouts'], 3)
        self.assertEqual([r['symbol'] for r in rows['工业']['high20_members']], ['A','D','E'])
        self.assertEqual(rows['工业']['high20_members'][0]['name'], 'Alpha')
        self.assertEqual(rows['能源']['high20_count'], 5)
        self.assertEqual(rows['能源']['high20_members'], [])

    def test_interactive_window_high_and_sorted_gainers(self):
        from modules.monitor.sector_rotation import sessions
        panel, sectors = sample([0]*5,[2, 4, 4, 0, -1])
        days=sessions('US',END,21)
        for bars_ in panel.values():
            for d in days:
                bars_.setdefault(d,(100,))
            bars_[days[0]]=(110,)
        panel['A'][days[-2]]=(102,)
        def read():
            report=sector_rotation('US',panel,sectors,{'A':'Alpha'},END,7,interactive=True)
            return next(g for g in report['groups'] if g['name']=='工业')
        row=read()
        self.assertEqual([x['symbol'] for x in row['gainers']],['B','C','A'])
        self.assertEqual([x['change'] for x in row['gainers']],[4,4,2])
        self.assertEqual(len(row['gainers']),row['up'])
        self.assertEqual([x['symbol'] for x in row['high_members']],['B','C'])
        del panel['B'][days[-2]]
        self.assertIsNone(read()['high_breakouts'])
        self.assertEqual(read()['up'],3)

    def test_only_same_members_change_breadth(self):
        panel,sectors = sample([-4,-2,0,1,1],[-2,1,2,3,4])
        sectors['L'] = sectors['A']
        panel['L'] = {BASE:(100,), END:(110,)}
        panel['SPY'] = bars(1,3)
        panel['M'] = bars(1,3)
        panel['M'][date(2026,12,22)] = (300,)
        panel['A'][date(2026,12,28)] = (500,)
        report = sector_rotation('US',panel,sectors,{},END,7)
        self.assertEqual((report['valid'],report['classified'],report['matched']),(12,12,11))
        self.assertEqual(report['quality'],'partial')
        first = report['groups'][0]
        self.assertEqual((first['name'],first['state'],first['count']),('工业','新共振',5))
        self.assertEqual(first['coverage_pct'],83.3)
        self.assertEqual((first['up'],first['previous_up'],first['breadth_change_pp']),(4,2,40))
        self.assertEqual((first['median_pct'],first['previous_median_pct'],first['excess_change_pp']),(2,0,2))
        self.assertEqual(report,sector_rotation('US',dict(reversed(list(panel.items()))),sectors,{},END,7))
        json.dumps(report,allow_nan=False)

    def test_state_changes(self):
        for old,now,state in [
            ([-1,-1,1,1,1], [2,2,2,2,2], '强化'),
            ([2]*5, [2]*5, '持续'),
            ([2]*5, [-1,3,3,3,3], '分化'),
            ([2]*5, [-2]*5, '退潮'),
            ([0]*5, [-1]*5, '未共振'),
        ]:
            panel,sectors = sample(old,now)
            report = sector_rotation('US',panel,sectors,{},END,7)
            self.assertEqual(report['quality'],'ok')
            self.assertEqual(next(r['state'] for r in report['groups'] if r['name']=='工业'),state)

    def test_overlap_and_market_minimum(self):
        panel,sectors = sample([1]*5, [2]*5)
        for symbol in 'LMNO':
            sectors[symbol] = sectors['A']
            panel[symbol] = {BASE:(100,), END:(121,)}
        report = sector_rotation('US',panel,sectors,{},END,7)
        weak = report['groups'][-1]
        self.assertEqual((weak['state'],weak['missing_reason']),('样本不足','low_sector_overlap'))
        self.assertIsNone(weak['median_pct'])
        self.assertIsNone(weak['breadth_change_pp'])
        for symbol in 'FG':
            del panel[symbol][PRIOR]
        report = sector_rotation('US',panel,sectors,{},END,7)
        self.assertEqual(report['missing_reason'],'insufficient_matched_market')
        self.assertIsNone(report['market_median_pct'])

    def test_holidays_and_window_boundaries(self):
        monday = date(2026,12,28)
        day = sector_rotation('HK',{},{},{},monday,1)
        self.assertEqual((day['baseline_date'],day['previous_baseline_date']),('2026-12-24','2026-12-23'))
        month = sector_rotation('US',{},{},{},END,30)
        self.assertEqual((month['baseline_date'],month['previous_baseline_date']),('2026-11-24','2026-10-23'))
        self.assertEqual(month['quality'],'missing')

    def test_unclassified_retained_in_both_market_medians(self):
        panel,sectors = sample([1]*5,[2]*5)
        for symbol in 'FGHIJK':
            sectors[symbol] = ('金融','iShares ITOT','2026-12-25')
        report = sector_rotation('US',panel,sectors,{},END,7)
        self.assertEqual((report['classified'],report['matched']), (5,11))
        self.assertEqual(report['market_median_pct'],0)
        self.assertEqual(report['previous_market_median_pct'],0)
        self.assertEqual(report['groups'][0]['state'],'持续')


class RotationEvidence(unittest.TestCase):
    def test_turnover_and_highs_require_paired_coverage(self):
        from modules.monitor.slow_trend import sessions
        calendar=sessions('HK',END,21)
        groups={str(1000+i).zfill(5):['金融' if i<5 else '工业','iShares EWH','2026-12-23'] for i in range(10)}
        panel={s:{d:(10+i,200 if d==END and label[0]=='工业' else 100) for i,d in enumerate(calendar)} for s,label in groups.items()}
        def read():
            return {r['name']:r for r in sector_rotation('HK',panel,groups,{},END,7)['groups']}
        self.assertEqual(read()['工业']['amount_share_change_pp'],16.67)
        self.assertEqual(read()['工业']['high20_breakouts'],5)
        panel['01000'][BASE]=(20,None)
        self.assertIsNone(read()['金融']['amount_share_pct'])
        del panel['01005'][calendar[1]]
        self.assertIsNone(read()['工业']['high20_breakouts'])
