"""Public-only, offline regression fixtures for the Agent report chain."""
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import agent_stock_events as ev
import agent_equity_context as ctx

PARENT = dict(snapshot_id='daily-sample', generated_at='2026-12-25T19:30:00+08:00',
              archive_date='2026-12-25', session_date={'CN':'2026-12-25','HK':'2026-12-24','US':'2026-12-24'})
DAY = '2026-12-25'


class Leads(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for folder in ('tg_daily_boards','daily_catalysts'):
            (self.root/'data'/folder).mkdir(parents=True)

    def seed(self, day=DAY, market='CN', symbol='000001', pub='2026-12-23T12:00:00+08:00',
             checked='2026-12-25T18:30:00+08:00', **extra):
        name = '示例公司'
        asset = dict(symbol=symbol, name=name, price_date=day, holdings='private-field')
        board = dict(date=day, market=market, board_source='tg_selected_snapshot', items=[asset])
        event = dict(symbol=symbol, name=name, title='示例公司签署战略合作协议',
                     url='https://finance.sina.com.cn/stock/article.html', published_at=pub,
                     source='新浪财经', kind='新闻', evidence='private-field')
        event.update(extra)
        data = dict(date=day,market=market,events={symbol:event},checked_at=checked,api_key='private-field')
        for folder, obj in [('tg_daily_boards',board),('daily_catalysts',data)]:
            (self.root/'data'/folder/f'{market}_{day}.json').write_bytes(ev.encode(obj))

    def data(self, days=1, market='CN'):
        return ev.build(self.root,PARENT,days)['markets'][market]

    def test_dates_and_no_internal_fields(self):
        self.seed()
        m = self.data()
        self.assertEqual(m['events'][0]['date'],'2026-12-23')
        self.assertFalse(m['events'][0]['published_on_first_match'])
        self.assertNotIn('private-field',str(m))
        self.assertIsNone(m['selected'][0]['new_to_5s'])
        self.assertEqual(m['coverage'],'observed')
        self.assertEqual(self.data(7)['coverage'],'partial')
        self.assertEqual(self.data(30)['expected_sessions'],22)

    def test_prior_five_complete_only(self):
        self.seed()
        for d in (18,21,22,23,24):
            self.seed(day=f'2026-12-{d}',symbol='000002')
        self.assertTrue(self.data()['selected'][0]['new_to_5s'])
        self.seed(day='2026-12-23')
        self.assertFalse(self.data()['selected'][0]['new_to_5s'])

    def test_no_lookahead_or_holiday_relabel(self):
        self.seed(checked='2026-12-25T19:31:00+08:00')
        self.assertEqual(self.data()['missing_sessions'][DAY],'outside_collection_cutoff')
        self.seed(day='2026-12-24',market='HK',symbol='01234',pub='2026-12-24T12:01:00+08:00')
        self.seed(day='2026-12-25',market='HK',symbol='04321')
        m = self.data(market='HK')
        self.assertTrue(m['previous_close_only'])
        self.assertEqual([r['symbol'] for r in m['selected']],['01234'])
        self.assertFalse(m['events'])

    def test_us_exact_archive_key_and_cutoff(self):
        def run(pub):
            self.seed(market='US',symbol='FOO',pub=pub,source='Yahoo Finance',
                      title='FOO announces merger',url='https://finance.yahoo.com/news/item.html?.tsrc=rss')
            return self.data(market='US')
        self.assertFalse(run('2026-12-24T18:00:01+00:00')['events'])
        r=run('2026-12-24T18:00:00+00:00')['events'][0]
        self.assertEqual(r['matched_sessions'],['2026-12-24'])
        self.assertEqual(r['url'],'https://finance.yahoo.com/news/item.html')

    def test_us_monday_when_friday_was_closed(self):
        monday=dict(PARENT,archive_date='2026-12-28',generated_at='2026-12-28T19:15:00+08:00')
        r=ev.build(self.root,monday,1)['markets']['US']
        self.assertTrue(r['previous_close_only'])
        self.assertEqual(r['session_date'],'2026-12-24')
        self.assertFalse(self.data(market='US')['previous_close_only'])

    def test_portal_rejects_unknown_parameters(self):
        self.seed(url='https://finance.sina.com.cn/stock/a.html?tracking=abc')
        self.assertFalse(self.data()['events'])
        row=dict(url='https://app.dahecube.com/nweb/pc/article.html?artid=12345?recid=10?qtype=0',
                 title='示例公司增资公告',kind='新闻',source='大河财立方',date=DAY,published_at=None)
        self.assertTrue(ev._public(row)['url'].endswith('?artid=12345'))
        self.assertIsNone(ev._public(dict(row,url=row['url']+'&password=abc')))

    def test_period_dedup_and_publication_window(self):
        self.seed()
        self.seed(day='2026-12-24')
        self.seed(day='2026-12-21',pub='2026-12-18T12:00:00+08:00')
        m = self.data(7)
        self.assertEqual(len(m['events']),1)
        self.assertEqual(m['events'][0]['matched_sessions'],['2026-12-24','2026-12-25'])
        self.assertEqual(m['excluded']['published_before_window'],1)
        self.assertEqual(len(m['selected'][0]['selected_sessions']),3)

    def test_corrupt_market_does_not_break_others_or_forge_alignment(self):
        self.seed()
        (self.root/f'data/daily_catalysts/CN_{DAY}.json').write_text('broken')
        self.assertEqual(self.data()['missing_sessions'][DAY],'invalid_event_file')
        self.assertEqual(self.data(market='US')['coverage'],'missing')
        other=dict(PARENT, session_date={'US':'2026-12-23'})
        self.assertEqual(ev.build(self.root,other,1)['markets']['US']['missing_reason'],'no_aligned_completed_session')

    def test_preview_rejected_all_formal_links_and_mutation(self):
        self.seed()
        for days,folder in ev.FOLDERS.items():
            obj = ev.build(self.root,PARENT,days)
            raw = ev.encode(obj)
            ref = ev.reference(days, DAY, raw)
            self.assertEqual(ref['path'],f'agent/v1/stock_events/{folder}/{DAY}.json')
            ev.validate(PARENT,days,ref,raw)
            self.assertEqual(ctx.event_path(PARENT,days,{'stock_events':ref},lambda p:raw),{ref['path']})
            with self.assertRaises(ValueError):
                ev.validate(PARENT,days,ref,raw+b' ')
            preview=ev.encode(ev.build(self.root,PARENT,days,preview=True))
            with self.assertRaises(ValueError):
                ev.validate(PARENT,days,ev.reference(days,DAY,preview),preview)


if __name__=='__main__':
    unittest.main()
