import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from modules.monitor import daily_catalyst as dc
from scripts.refresh_daily_catalyst import latest


def board(market='CN', day='2026-12-25', symbol='600111', name='北方稀土'):
    return dict(market=market, date=day, items=[
        dict(symbol=symbol, name=name, catalyst_tags='DailyRank高流动性异动 +10%')])


def filing(symbol='600111', market='A', stamp='2026-12-24 17:31:20:111'):
    return dict(codes=[dict(stock_code=symbol, ann_type=market)], title='控股股东增持计划公告',
                display_time=stamp, art_code='AN202612231833043695', notice_date='2026-12-25')


def sina(title, stamp='2026-12-25 12:50', url='https://finance.sina.com.cn/test.shtml'):
    return (stamp.replace(' ', '&nbsp;') + "&nbsp;&nbsp;<a target='_blank' href='" +
            url + "'>" + title + '</a>').encode('gb18030')


class TestCatalyst(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        change = patch.object(dc, 'DIRECTORY', self.root)
        change.start()
        self.addCleanup(change.stop)
        fetch = patch.object(dc, '_fetch')
        self.fetch = fetch.start()
        self.addCleanup(fetch.stop)

    def feed(self, filings=(), news=b''):
        self.fetch.side_effect = lambda url, **kw: (
            json.dumps(dict(data=dict(list=filings))).encode() if 'eastmoney' in url else news)

    def test_exact_exchange_symbol_and_disclosure_time(self):
        self.feed([filing('600112'), filing(market='H'), filing(stamp='2026-12-25 15:00:01:111'),
                   filing(stamp='2026-12-20 23:59:59:111'), filing(stamp='2026-12-24')])
        self.assertEqual(dc.collect(board())['events'], {})
        self.feed([filing(market='A,SHA')], sina('北方稀土计划新建项目并投产'))
        event = dc.collect(board())['events']['600111']
        self.assertEqual(event['published_at'], '2026-12-24T17:31:20+08:00')
        self.assertEqual(event['kind'], '公告')

    def test_skip_quote_only_marketing_unrelated_stale_and_bad_links(self):
        self.feed(news=b''.join([
            sina('北方稀土涨停、A股大涨'), sina('其他公司出示注册证'), sina('16001110中标'),
            sina('北方稀土正式投产', url='https://finance.sina.com.cn@evil.invalid/test'),
            sina('北方稀土正式投产', url='javascript:alert(1)'),
            sina('北方稀土正式投产', stamp='2026-12-25 15:01')]))
        self.assertEqual(dc.collect(board())['events'], {})
        self.feed(news=sina('北方稀土获批注册证', stamp='2026-12-21 00:00'))
        self.assertEqual(dc.collect(board())['events']['600111']['title'], '北方稀土获批注册证')

    def test_sidecar_no_network_no_mutation_and_corruption(self):
        original = board()
        self.assertIsNone(dc.attach_daily_catalysts(original)['items'][0]['catalyst_event'])
        self.fetch.assert_not_called()
        self.feed([filing()])
        dc.refresh(original)
        self.fetch.reset_mock()
        self.assertIsNotNone(dc.attach_daily_catalysts(original)['items'][0]['catalyst_event'])
        self.assertNotIn('catalyst_event', original['items'][0])
        for other in [board(day='2026-12-24'), board(name='同代码新名称'), board(symbol='000111')]:
            self.assertIsNone(dc.attach_daily_catalysts(other)['items'][0]['catalyst_event'])
        path = dc._path('CN', '2026-12-25')
        data = json.loads(path.read_text())
        data['events']['600111']['published_at'] = '2026-12-25T15:01:00+08:00'
        path.write_text(json.dumps(data))
        self.assertIsNone(dc.attach_daily_catalysts(original)['items'][0]['catalyst_event'])
        path.write_text('not json')
        self.assertIsNone(dc.attach_daily_catalysts(original)['items'][0]['catalyst_event'])
        self.fetch.assert_not_called()

    def test_outage_keeps_previous_verified_event(self):
        self.feed([filing()])
        before = dc.refresh(board())['events']
        self.fetch.side_effect = TimeoutError()
        with self.assertLogs(dc.LOG, 'WARNING'):
            after = dc.refresh(board())['events']
        self.assertEqual(before, after)
        self.assertTrue(after)

    def test_hk_half_day_and_latest_session(self):
        template = ('<li><a target="_blank" href="https://finance.sina.com.cn/article" '
                    'title="药明生物因购股权获行使而发行187万股">标题</a> '
                    '<span class="rt">2026-12-24 12:00:{}</span></li>')
        hk = board('HK', '2026-12-24', '02269', '药明生物')
        for second, expected in [('00', True), ('01', False)]:
            self.feed(news=template.format(second).encode('gb18030'))
            self.assertEqual(bool(dc.collect(hk)['events']), expected)
        for day in (24, 25, 26):
            (self.root / f'HK_2026-12-{day}.json').touch()
        with patch('scripts.refresh_daily_catalyst.BOARD_DIR', self.root):
            self.assertEqual(latest('HK'), '2026-12-24')
        with self.assertRaises(ValueError):
            dc.window('US', '2026-12-26')

    def test_us_alias_rss_identity_timezone_and_early_close(self):
        us = board('US', '2026-12-25', '105.ONDS', 'Ondas Inc')
        template = ('<rss><channel><title>Yahoo! Finance: {} News</title><item>'
                    '<title>{} Secures Army Contract</title><link>https://finance.yahoo.com/news/test</link>'
                    '<pubDate>Thu, 24 Dec 2026 {} +0000</pubDate></item></channel></rss>')
        for ticker, title, time in [('ONDS', 'Other', '17:00:00'), ('XYZ', 'ONDS', '17:00:00'),
                                    ('ONDS', 'ONDS', '18:00:01')]:
            self.fetch.return_value = template.format(ticker, title, time).encode()
            self.assertEqual(dc.collect(us)['events'], {})
        self.fetch.return_value = template.format('ONDS', 'Ondas', '18:00:00').encode()
        event = dc.collect(us)['events']['ONDS']
        self.assertEqual(event['published_at'], '2026-12-24T13:00:00-05:00')


if __name__ == '__main__':
    unittest.main()
