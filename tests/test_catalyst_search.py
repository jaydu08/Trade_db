"""Tests use fake articles, a fake transport, and a private SQLite ledger."""
from datetime import date, datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch, Mock

from modules.monitor import daily_catalyst as dc, catalyst_provider as cp, catalyst_evidence as ce
from modules.monitor.catalyst_search import enrich, selected

TITLE = '中国核电签署新能源项目投资协议'
URL = 'https://finance.sina.com.cn/test/2026-12-21/article-1111.shtml'
QUOTE = '中国核电与合作方签署新能源项目投资协议'
ANSWER = dict(id=0,evidence=QUOTE,summary_zh='中国核电签署新能源投资协议')
SESSION = '2026-12-25'


def article(**changes):
    hit = dict(title=TITLE, url=URL, date='2026-12-21T00:00:00+08:00',
               authority=3, content=TITLE+' 发布时间 2026年12月21日 11:22 '+QUOTE+'。公司将进一步披露本次投资计划。')
    return dict(hit, **changes)


def board():
    return dict(market='CN', date=SESSION, items=[dict(name='中国核电',symbol='601985',rank=1,price=15)])


def screen(*items):
    return ce.screen(items,'CN','601985','中国核电',dc.window('CN',SESSION))


class Checks(unittest.TestCase):
    def test_no_index_midnight_or_recycled_timestamp(self):
        self.assertFalse(screen(article(content=TITLE+QUOTE*3),
                                article(content='更新时间 2026-12-21 09:00 '+QUOTE*3),
                                article(content='2026/11/21 09:00 '+QUOTE*3+' 更新 2026-12-21 10:00'),
                                article(content='2026-12-25 15:00:01 '+QUOTE*3),
                                article(content='2026-12-20 23:59:59 '+QUOTE*3)))
        self.assertEqual(screen(article())[0]['published_at'],'2026-12-21T11:22:00+08:00')

    def test_date_only_never_assume_midnight_or_end_day(self):
        h=article(url='https://stock.stockstar.com/RB20261221000178.shtml',
                  content='中国核电12月21日在投资者关系平台上答复投资者 '+QUOTE*3)
        r=screen(h)[0]
        self.assertIsNone(r['published_at'])
        self.assertEqual(r['date'],'2026-12-21')
        self.assertFalse(screen(dict(h,date='2026-12-25T00:00:00+08:00',
                                    content=h['content'].replace('21日','25日'),url=h['url'].replace('1221','1225'))))

    def test_half_day_and_issuer(self):
        day=dc.window('HK','2026-12-24')
        h=article(title='某公司签署战略合作协议',content='2026-12-24 12:00:00 '+QUOTE*4,date='2026-12-24T00:00:00+08:00')
        self.assertTrue(ce.screen([h],'HK','02269','某公司',day))
        h['content']=h['content'].replace('12:00:00','12:00:01')
        self.assertFalse(ce.screen([h],'HK','02269','某公司',day))
        self.assertFalse(ce.related('CN','002594','比亚迪','比亚迪电子签署新订单'))
        self.assertFalse(ce.related('US','AI','C3.ai','Microsoft announces AI deployment'))
        self.assertFalse(ce.related('US','ON','ON Semiconductor','FOCUS ON NVIDIA earnings'))
        self.assertTrue(ce.related('US','BRK.B','Berkshire Hathaway','BRK-B announces buyback'))
        self.assertFalse(ce.related('US','GBTC','灰度比特币ETF','Overall Bitcoin ETF outflows',True))
        self.assertTrue(ce.related('US','GBTC','灰度比特币ETF','GBTC weekly net outflows',True))

    def test_no_redirect_foreign_hosts_or_news_noise(self):
        self.assertFalse(screen(article(authority=0),article(url='http://finance.sina.com.cn/article'),
                                article(url=URL.replace('cn/', 'cn@evil.invalid/')),
                                article(url=URL.replace('cn/', 'cn.evil.invalid/')),
                                article(url='https://finance.sina.com.cn/redirect?url=x'),
                                article(title='中国核电成交额涨停板'),article(title='中国核电ETF发布新费率'),
                                article(title='另一家公司签署战略投资协议'),
                                article(title='牛熊证发行挂钩中国核电'),article(content=None)))

    @patch('modules.monitor.catalyst_evidence._sec_records')
    def test_edgar_matches_ticker_document_acceptance_and_actual_early_close(self,sec):
        docs=dict(accessionNumber=['0001234567-26-123456'],primaryDocument=['r.htm'],
                  acceptanceDateTime=['2026-12-24T18:00:00Z'],form=['8-K'])
        sec.return_value=dict(tickers=['ABCD'],filings=dict(recent=docs))
        url='https://www.sec.gov/Archives/edgar/data/1234567/000123456726123456/r.htm'
        hit=article(url=url,title='8-K',content='ABCD Item 1.01 Entry into an agreement to acquire assets')
        def read(**kwargs):
            return ce.screen([dict(hit,**kwargs)],'US','ABCD','ABCD Inc',dc.window('US',SESSION))
        self.assertEqual(read()[0]['published_at'],'2026-12-24T13:00:00-05:00')
        self.assertFalse(read(url=url.replace('/r.htm','/y.htm')))
        docs['acceptanceDateTime'][0]='2026-12-24T18:00:01Z'
        self.assertFalse(read())
        docs['acceptanceDateTime'][0]='2026-12-23T18:00:00Z'
        sec.return_value['tickers']=['OTHER']
        self.assertFalse(read())

    def test_no_fabricated_citations_or_amounts(self):
        api=Mock()
        for answer in (dict(ANSWER,id=-1),dict(ANSWER,id=True),dict(ANSWER,id=3),
                       dict(ANSWER,evidence='此句并不在新闻原文中'),dict(ANSWER,summary_zh='披露投资超过999亿元'),
                       dict(ANSWER,summary_zh='建议买入中国核电'),dict(ANSWER,summary_zh='点击 https://bad.invalid')):
            api.summarize.return_value=answer
            self.assertIsNone(selected(api,dict(market='CN',symbol='601985',close=SESSION),screen(article())))
        api.summarize.return_value=dict(ANSWER,url='https://fake.invalid',date='2099-01-01')
        event=selected(api,dict(market='CN',symbol='601985',close=SESSION),screen(article()))
        self.assertEqual(event['url'],URL)
        self.assertEqual(event['date'],'2026-12-21')
        self.assertNotIn('excerpt',event)

    def test_translation_preserves_currency_ceiling_and_question(self):
        title='Company wins contract valued at up to $500 Million'
        self.assertIsNotNone(ce.clean_summary('公司获最高5亿美元合同',title))
        self.assertIsNone(ce.clean_summary('公司获最高500亿美元合同',title))
        self.assertIsNone(ce.clean_summary('公司获5亿美元合同',title))
        self.assertIsNone(ce.clean_summary('公司获最高5亿美元合同','Contract capped at 5 units'))
        title='What does the company owe after a $100 Million ruling?'
        self.assertIsNone(ce.clean_summary('裁决后公司须支付1亿美元',title))
        self.assertTrue(ce.clean_summary('1亿美元裁决后公司应付多少？',title))

    def test_sec_table_comma_before_hanzi(self):
        title='1,500 $ 68.3 $ 45,551 855,000 $ 64.42 $ 75,340'
        self.assertTrue(ce.clean_summary('本期购入1,500枚，总持有855,000枚。',title))
        self.assertIsNone(ce.clean_summary('本期购入1,501枚，总持有855,000枚。',title))

    def test_same_evidence_prefers_direct_publisher_link(self):
        api=Mock()
        api.summarize.return_value=ANSWER
        direct=screen(article())[0]
        gated=dict(direct,source='同花顺',url='https://stock.10jqka.com.cn/20261221/c1234.shtml')
        options=[gated,direct]
        context=dict(market='CN',symbol='601985',close=SESSION)
        self.assertEqual(selected(api,context,options)['url'],URL)
        direct['excerpt']='另一篇没有引文的报道'
        self.assertEqual(selected(api,context,options)['url'],gated['url'])

    def test_reprint_needs_publisher_and_code(self):
        url='https://www.sohu.com/a/123456_122014422?scm=tracking'
        body='2026-12-21 11:22 来源: 新浪财经 中国核电（601985）'+QUOTE*2
        self.assertEqual(screen(article(url=url,content=body))[0]['url'],url.split('?')[0])
        self.assertFalse(screen(article(url=url.replace('122014422','111'),content=body)))
        self.assertFalse(screen(article(url=url,content=body.replace('新浪财经','社区论坛'))))
        self.assertFalse(screen(article(url=url,content=body.replace('601985','601111'))))

    def test_nontraded_is_not_purchase(self):
        self.assertIsNone(ce.clean_summary('公司董事大幅买入股份','非交易权益变动'))


class Integration(unittest.TestCase):
    def setUp(self):
        work=TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.directory=Path(work.name)
        root=patch.object(dc,'DIRECTORY',self.directory)
        root.start()
        self.addCleanup(root.stop)
        self.http=Mock()
        self.api=cp.DeepSeek(self.directory,'fake',self.http)
        self.addCleanup(self.api.close)
        def respond(url,**kwargs):
            body=kwargs['json']
            self.assertEqual(kwargs['headers']['Authorization'],'Bearer fake')
            if url=='https://api.deepseek.com/v1/tools/search':
                self.assertEqual(body['count'],24)
                self.assertTrue(body['need_content'])
                raw={'results':[article()]}
            else:
                self.assertEqual(url,'https://api.deepseek.com/chat/completions')
                self.assertEqual(body['model'],'deepseek-flash')
                self.assertEqual(body['thinking'],{'type':'disabled'})
                raw=dict(choices=[dict(finish_reason='stop',message={'content':json.dumps(ANSWER)})],
                         usage=dict(prompt_tokens=123,completion_tokens=11))
            return Mock(status_code=200,json=Mock(return_value=raw))
        self.http.post.side_effect=respond

    def job(self):
        return dict(market='CN',date=SESSION,events={})

    def test_repeated_job_no_double_charge_and_ui_local_only(self):
        original=board()
        with patch.object(dc,'collect',side_effect=lambda _:self.job()):
            first=dc.refresh(original,self.api)
            self.assertEqual(first['supplement']['added'],1)
            self.assertEqual(self.http.post.call_count,2)
            dc.refresh(original,self.api)
            dc.refresh(original)
            r=dc.attach_daily_catalysts(original)['items'][0]['catalyst_event']
            self.assertEqual(r['summary_zh'],ANSWER['summary_zh'])
            self.assertNotIn('evidence',r)
            self.assertNotIn('catalyst_event',original['items'][0])
            dc._path('CN',SESSION).unlink()
            dc.refresh(original,self.api)
            self.assertEqual(self.http.post.call_count,2)
            self.assertEqual(self.api.db.execute('SELECT sum(input_tokens),sum(output_tokens) FROM usage').fetchone(),(123,11))

    def test_cached_events_checked_again(self):
        data=self.job()
        enrich(board(),data,self.api)
        for k,v in (('name','别的公司'),('source','假来源'),('published_at','2026-12-25T15:00:01+08:00'),
                    ('url','javascript:void(0)'),('title','另一家公司签署协议'),('summary_zh','未披露的999亿订单')):
            payload=dict(data['events']['601985'], **{k:v})
            with patch.object(dc,'_read',return_value={'601985':payload}):
                self.assertIsNone(dc.attach_daily_catalysts(board())['items'][0]['catalyst_event'])

    def test_free_and_paid_read_failure(self):
        data=self.job()
        data['events']['601985']=dict(title=TITLE,url=URL)
        enrich(board(),data,self.api)
        self.http.post.assert_not_called()
        self.http.post.side_effect=TimeoutError('details must not be logged')
        with self.assertLogs('modules.monitor.catalyst_search') as log:
            enrich(board(),self.job(),self.api)
            enrich(board(),self.job(),self.api)
        self.assertNotIn('details must not',str(log.output))
        self.assertEqual(self.http.post.call_count,1)

    def test_bounded_requests_and_negative_cache(self):
        self.http.post.side_effect=None
        self.http.post.return_value=Mock(status_code=200,json=Mock(return_value={'results':[]}))
        with patch.dict(cp.LIMITS,search=2):
            for _ in range(2):
                data=self.job()
                enrich(board(),data,self.api)
                self.assertEqual(data['supplement']['no_dated_event'],1)
            with self.assertRaises(cp.Unavailable):
                self.api.search('different','query',screen)
        self.assertEqual(self.http.post.call_count,2)

    def test_auth_quota_and_throttle_open_circuit(self):
        self.http.post.side_effect=None
        for status in (401,402,403,429):
            self.api.stopped=False
            self.http.post.return_value=Mock(status_code=status)
            with self.assertRaises(cp.Unavailable):
                self.api.search(str(status),'query',screen)
            self.assertTrue(self.api.stopped)
        self.assertEqual(self.http.post.call_count,4)


if __name__=='__main__':
    unittest.main()
