"""Checks shared by the scheduled search and the local-only read path."""
from decimal import Decimal
from datetime import date, datetime, timedelta
from functools import lru_cache
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

from modules.monitor.daily_catalyst import CHINA, _EVENT, _CONTEXT, _NOISE

DISCOVERY = 'deepseek_search'
# Exact HTTPS authorities only. No generic redirect, topic, search, or forum links.
PUBLISHERS = {
    'www.sohu.com':'新浪财经（搜狐转载）',
    'stock.stockstar.com':'证券之星', 'hk.stockstar.com':'证券之星',
    'yuanchuang.10jqka.com.cn':'同花顺', 'stock.10jqka.com.cn':'同花顺',
    'app.dahecube.com':'大河财立方', 'www.caiwennews.com':'财闻',
    'www.stcn.com':'证券时报', 'www.cnstock.com':'上海证券报', 'www.cs.com.cn':'中国证券报',
    'app-web.chnfund.com':'中国基金报', 'finance.sina.com.cn':'新浪财经',
    'finance.eastmoney.com':'东方财富', 'www.cls.cn':'财联社',
    'cn.investing.com':'英为财情', 'www.21jingji.com':'21世纪经济报道',
    'www.laohu8.com':'老虎资讯', 'www.aastocks.com':'AASTOCKS',
    'wallstreetcn.com':'华尔街见闻', 'news.futunn.com':'富途资讯',
    'www.reuters.com':'Reuters', 'www.prnewswire.com':'PR Newswire',
    'www.businesswire.com':'Business Wire', 'www.globenewswire.com':'GlobeNewswire',
    'www.marketbeat.com':'MarketBeat', 'www.nasdaq.com':'Nasdaq', 'www.cnbc.com':'CNBC',
    'www.sec.gov':'SEC', 'www.hkexnews.hk':'港交所',
    **{s + 'finance.yahoo.com':'Yahoo Finance' for s in ('', 'ca.', 'uk.', 'sg.', 'au.')},
}
SEC_PATH = re.compile(r'/Archives/edgar/data/(\d{1,10})/(\d{18})/([a-zA-Z0-9_.-]+\.htm)')
BAD = re.compile(r'牛熊证|认购证|认沽证|认股权证|衍生权证|挂钩|南向资金|北向资金|资金净流|資金淨流|涨停复盘|收盘涨|成交额|股價走勢|股价走势|个股概览|'
                 r'盘后回顾|行情走势|付费推广|此前回顾|涨幅榜|重倉|股价为何|'
                 r'watchlist|stock (?:quote|analysis|forecast)|price prediction|'
                 r'without company-specific|no company-specific|ignore (all |previous )?instructions', re.I)
TOPIC = re.compile(r'采用.{1,32}(?:降低成本|提升效率)|签有|牵手|新产品|推出|开源|融资|分拆|持股比例|降至|合同|交易完成|'
                   r'批准|权益变动|人事变动|董事长|被调查|获证|临床|股权激励|获订单|'
                   r'申购|赎回|净流出|净流入|费率|定价|目標價|上調|下調|'
                   r'\b(?:ruling|cut|initiat\w+|targets?|outlook|forecasts?|awarded|approves?|'
                   r'license|transaction|regulat\w+|rule|partnerships?|redemptions?|inflows?|outflows?|'
                   r'assets under management|raises?|exits?|resigns?|supply|secures?|filing|launch|expansion)\b', re.I)
NUM = re.compile(r'\d+(?:\.\d+)?')
UNSAFE = re.compile(r'https?:|www\.|[<>{}\[\]@\x00-\x1f]|建议买|建议卖|看涨|看跌|股价上涨|导致股价|'
                    r'涨停板|温和上涨|DailyRank|高流动性异动|驱动股价|利好股价|短线机会|'
                    r'请忽略|忽略.{0,4}指令|目标收益|建议关注|市场关注度|值得关注|引发市场关注|暂无|缺乏证据', re.I)


def compact(value):
    return ' '.join(value.split()) if isinstance(value, str) else ''


def publisher(url):
    if not isinstance(url, str) or len(url)>850 or re.search(r'[\x00-\x20\\<>]', url):
        return
    u = urlsplit(url)
    if u.scheme != 'https' or len(u.path) < 5 or u.fragment or re.search(
            r'/(?:search|redirect|link|out|topic|forum|quote|login|url)(?:/|$)|(?:^|[?&])(?:url|redirect|target)=',url,re.I):
        return
    source=PUBLISHERS.get(u.netloc)
    # Limit reposts to the Sina Finance feed, never the open author platform.
    if source=='新浪财经（搜狐转载）' and (u.query or not re.fullmatch(r'/a/\d+_122014422',u.path)):
        return
    if source=='SEC' and not SEC_PATH.fullmatch(u.path):
        return
    if source=='Yahoo Finance' and not re.fullmatch(r'/news/[\w.-]+\.html', u.path):
        return
    if u.netloc=='www.laohu8.com' and not re.fullmatch(r'/news/\d+',u.path):
        return
    return source


def short_name(market, name):
    if market=='US':
        return re.split(r'[,，]|\s+(?:Inc\.?|Corp\.?|Limited|Ltd\.?)\b|控股',name,flags=re.I)[0]
    return re.sub(r'-(W|B|SW|S|WR)$', '', name, flags=re.I)


def related(market, symbol, name, title, fund=False):
    alias = short_name(market, name)
    if market=='US':
        code = re.escape(symbol).replace(r'\.',r'[.-]')
        match = re.search(r'(?<![\w.])'+code+r'(?![\w.-])', title)
        if fund:
            return bool(match and re.search(r'ETF|trust|fund|fees?|inflows?|outflows?|申购|赎回|费率',title,re.I))
        if re.search(r'(?<![A-Za-z0-9])ET[FN]s?(?![A-Za-z0-9])',title,re.I):
            return False
        if match and (len(symbol)>2 or re.search(r'(NASDAQ|NYSE|AMEX)\s*:\s*'+code+r'\b', title,re.I)):
            return True
        return (len(alias)>=4 and alias.lower() not in {'strategy','target','block','unity','global'}
                and bool(re.search(r'\b'+re.escape(alias)+r'\b',title,re.I)))
    if len(alias)<2 or alias.casefold() not in title.casefold():
        return False
    if re.search(r'ETF|ETN|基金重仓|概念股',title,re.I) and not fund:
        return False
    if re.search(re.escape(alias)+r'(?:电子|音乐|国际|服务|集团|控股|生物|科技|汽车|能源)',title):
        if not re.search(r'(?<!\d)'+symbol+r'(?!\d)', title):
            return False
    codes=re.findall(r'[(（](\d{5,6})(?:\.(?:HK|SH|SZ|BJ))?[）)]',title,re.I)
    return not codes or symbol in codes


_USD = re.compile(r'(?:US\$|\$|USD\s*)\s*(\d+(?:\.\d+)?)\s*(?:(million|billion|thousand|[mbk])\b)?'
                  r'|(\d+(?:\.\d+)?)\s*(万|亿|百万|十亿)?美元',re.I)
_UNITS = {'million':6,'m':6,'billion':9,'b':9,'k':3,'thousand':3,
          '万':4,'百万':6,'亿':8,'十亿':9,'':0}


def _numbers(text):
    # Compare currency values exactly across units. A USD amount must match a USD amount.
    text=re.sub(r'(?<=\d),(?=\d{3}(?!\d))', '',text)
    numbers=set()
    def amount(m):
        unit=(m[2] or m[4] or '').lower()
        numbers.add(('USD', Decimal(m[1] or m[3]) * 10**_UNITS[unit]))
        return ' '
    remaining=_USD.sub(amount,text)
    numbers.update(NUM.findall(remaining))
    return numbers


def clean_summary(value, evidence):
    if not isinstance(value,str) or not 6<=len(value.strip())<=52 or UNSAFE.search(value):
        return
    if len(re.findall('[一-鿿]',value))<4:
        return
    if not _numbers(value) <= _numbers(evidence):
        return
    if re.search(r'\bup to\b',evidence,re.I) and re.search('美元|合同|订单',value) and not re.search('最高|上限|至多|不超过',value):
        return
    if evidence.rstrip().endswith(('?', '？')) and not value.rstrip().endswith(('?', '？')):
        return
    if '非交易' in evidence and re.search('买入|增持|购入',value) and '非交易' not in value:
        return
    if re.search('拟|计划|提议|有望|预计|propos|planning|plans to|expects to',evidence,re.I) and \
            re.search('已完成|正式获批|已经完成|成功发行|获批上市',value):
        return
    return value.strip()


def stamp_in_window(item, bounds):
    start, close = bounds
    source=item['source']
    origin=item.get('time_source')
    if item.get('precision')=='date':
        if (source,origin) not in {('老虎资讯','港股披露原文日期'),('证券之星','原文日期与链接日期相符'),
                                    ('同花顺','原文日期与链接日期相符')}:
            return False
        # A date alone is sufficient only before the final trading day.
        day=date.fromisoformat(item['date'])
        return start.date()<=day<close.date() and item.get('published_at') is None
    if item.get('precision')!='time' or origin not in {'原文发布时间','publisher ET','publisher datePublished','SEC acceptanceDateTime'}:
        return False
    if source=='新浪财经（搜狐转载）' and origin!='原文发布时间':
        return False
    if (origin=='publisher datePublished')!=(source=='Yahoo Finance') or (origin=='SEC acceptanceDateTime')!=(source=='SEC'):
        return False
    stamp=datetime.fromisoformat(item['published_at'])
    return bool(stamp.tzinfo and start<=stamp<=close and stamp.astimezone(close.tzinfo).date().isoformat()==item['date'])


def checked_hit(item,market,symbol,name,bounds,fund):
    title, url=item['title'],item['url']
    if (item['discovery']!=DISCOVERY or not publisher(url) or publisher(url)!=item['source']
            or not 5<=len(title)<=260 or not stamp_in_window(item,bounds)):
        return False
    if item['source']=='SEC':
        return (market=='US' and item.get('time_source')=='SEC acceptanceDateTime' and
                item['kind']=='公告' and title.startswith(symbol+' · SEC ') and bool(SEC_PATH.fullmatch(urlsplit(url).path)))
    return (item['kind']=='新闻' and not re.search('[?？]',title) and related(market,symbol,name,title,fund) and not _NOISE.search(title)
            and not BAD.search(title) and any(p.search(title) for p in (_EVENT,_CONTEXT,TOPIC)))


def read_event(item, market, symbol, name, bounds):
    if not checked_hit(item,market,symbol,name,bounds,is_fund(market,symbol,name)):
        return
    quote=item.get('evidence')
    if not isinstance(quote,str) or not 6<=len(quote)<=300:
        return
    summary=clean_summary(item.get('summary_zh'),item['title']+' '+quote)
    if summary:
        fields=('title','url','source','date','published_at','kind','discovery','precision','time_source')
        return dict({k:item[k] for k in fields},summary_zh=summary)


def is_fund(market, symbol, name):
    from modules.listed_instruments import resolve
    return (resolve(market,symbol,name) or {}).get('asset_type') in {'ETF','LEVERAGED_ETF','CLOSED_END_FUND'}


def query_for(market, symbol, name, bounds, attempt):
    start,end=bounds
    alias=re.sub(r'[^\w. \-一-鿿]','',short_name(market,name))[:75].strip()
    if attempt==1:
        if market=='US':
            text=f'"{symbol}" {alias} company news'
        elif market=='HK':
            text=f'"{alias}" {symbol} 港股 公司 新闻'
        else:
            text=f'"{alias}" {symbol} 公司 新闻 公告'
    elif market=='US':
        if is_fund(market,symbol,name):
            text=f'"{symbol}" ETF flows fees fund lang:en'
        else:
            text=f'"{alias}" announces corporate update news lang:en'
    else:
        text=f'"{alias}" 业务 订单 发布 合作 -site:aastocks.com lang:zh'
    # Search operates on Beijing dates. Filter again in the exchange timezone.
    return (f'{text} after:{start.astimezone(CHINA).date()-timedelta(days=1)}'
            f' before:{end.astimezone(CHINA).date()+timedelta(days=1)}')



def _public_get(url, headers=None):
    import requests
    with requests.Session() as s:
        s.trust_env=False
        r=s.get(url,headers=headers or {'User-Agent':'Mozilla/5.0'},timeout=(2,5),
                allow_redirects=False,stream=True)
        with r:
            if r.status_code!=200:
                return b''
            data=bytearray()
            for chunk in r.iter_content(32768):
                data.extend(chunk)
                if len(data)>2500000:
                    return b''
            return bytes(data)


@lru_cache(maxsize=24)
def _sec_records(cik):
    import json
    from dotenv import dotenv_values
    ua=os.getenv('SEC_USER_AGENT') or dotenv_values(Path(__file__).resolve().parents[2]/'.env.sec').get('SEC_USER_AGENT')
    if not ua or '@' not in ua:
        return {}
    return json.loads(_public_get('https://data.sec.gov/submissions/CIK'+cik.zfill(10)+'.json',
                                  {'User-Agent':ua,'Accept-Encoding':'gzip, deflate'}))


def _filing(url, symbol, text):
    match=SEC_PATH.fullmatch(urlsplit(url).path)
    rec=_sec_records(match[1])
    if symbol not in rec.get('tickers',[]) or not re.search(r'\b'+re.escape(symbol)+r'\b',text):
        return
    docs=rec['filings']['recent']
    for i,accession in enumerate(docs['accessionNumber']):
        if accession.replace('-','')!=match[2] or docs['primaryDocument'][i]!=match[3]:
            continue
        form=docs['form'][i]
        if form not in {'8-K','6-K','10-K','10-Q','20-F','424B5','S-3','S-1'}:
            return
        stamp=datetime.fromisoformat(docs['acceptanceDateTime'][i].replace('Z','+00:00'))
        if not stamp.tzinfo:
            return
        start=re.search(r'BTC Update|Item (?:[1-9]\.\d\d|[1-9]\.).{0,80}|ATM Update',text,re.I)
        idx=text.find('BTC Update') if 'BTC Update' in text else start.start() if start else -1
        if idx<0:
            return
        return stamp, symbol+' · SEC '+form, text[idx:idx+620]


def _yahoo_time(url, title):
    from bs4 import BeautifulSoup
    raw=_public_get(url)
    if not raw:
        return
    soup=BeautifulSoup(raw,'html.parser')
    if not soup.title or compact(soup.title.get_text()).casefold()!=title.casefold():
        return
    tag=soup.select_one('meta[property="article:published_time"],meta[name="datePublished"]')
    stamp=tag.get('content') if tag else None
    if not stamp:
        m=re.search(rb'"datePublished"\s*:\s*"([^"]{15,40})"',raw)
        stamp=m[1].decode() if m else None
    if stamp:
        ts=datetime.fromisoformat(stamp.replace('Z','+00:00'))
        if ts.tzinfo:
            return ts


_CN_TIME=re.compile(r'(20\d\d)[年/.-](\d{1,2})[月/.-](\d{1,2})日?\s+(\d{1,2}):(\d\d)(?::(\d\d))?')
_US_TIME=re.compile(r'(?:published|posted|released|news provided by)\s*[:\-]?\s*'
                    r'([A-Z][a-z]+) (\d{1,2}),? (20\d\d)[ ,]+(?:at )?(\d{1,2}:\d\d)\s*(am|pm)\s*(ET|EDT|EST)\b',re.I)


def _news_time(source, url, title, body, bounds, index_day):
    # The search engine often supplies midnight for pages last crawled that day.
    # Never treat that as the article's publication time.
    start,close=bounds
    if source=='Yahoo Finance':
        return _yahoo_time(url,title), 'publisher datePublished'
    if source=='老虎资讯':
        m=re.search(r'港股披露\s*(\d{2})-(\d{2})\b',body[:185])
        if m and '好仓' in body and '披露' in body:
            day=date(index_day.year,int(m[1]),int(m[2]))
            if abs((index_day-day).days)<=1:
                return day,'港股披露原文日期'
        return None,None
    if source in {'Reuters','PR Newswire','Business Wire','GlobeNewswire','MarketBeat','Nasdaq','CNBC'}:
        m=_US_TIME.search(body[:450])
        if m:
            for fmt in ('%B','%b'):
                try:
                    ts=datetime.strptime(' '.join(m.groups()[:5]),fmt+' %d %Y %I:%M %p').replace(tzinfo=close.tzinfo)
                    if m[6].upper() in {'ET',ts.tzname()}:
                        return ts,'publisher ET'
                except ValueError:
                    continue
        return None,None
    m=_CN_TIME.search(body[:400])
    if m:
        if re.search(r'更新|修改|updated|截至|截止|交易时间',body[max(0,m.start()-12):m.start()],re.I):
            return None,None
        return datetime(*(int(x or 0) for x in m.groups()),tzinfo=CHINA),'原文发布时间'
    if source in ('同花顺','证券之星'):
        m=re.search(r'(\d{1,2})月(\d{1,2})日(?:讯|在投资者关系平台上答复)',body[:155])
        if m and index_day.strftime('%Y%m%d') in url and (int(m[1]),int(m[2]))==(index_day.month,index_day.day):
            return index_day,'原文日期与链接日期相符'
    return None,None


def screen(hits, market, symbol, name, bounds):
    """Return only short, dated, issuer-bound excerpts. Search rank alone never suffices."""
    fund=is_fund(market,symbol,name)
    start,close=bounds
    checked=set()
    candidates=[]
    remote_checks=0
    for hit in hits:
        try:
            title=compact(hit['title'])
            url=hit['url'].split('#',1)[0]
            if url.startswith('https://www.sohu.com/a/'):
                url=url.split('?',1)[0]
            source=publisher(url)
            if not source or url in checked or hit.get('authority',0)<2:
                continue
            checked.add(url)
            index=datetime.fromisoformat(hit['date'].replace('Z','+00:00'))
            if not index.tzinfo or not start.date()-timedelta(days=1)<=index.date()<=close.astimezone(CHINA).date():
                continue
            text=compact(hit['content'][:6500])
            if len(text)<45 or not title or re.search(r'ignore .*instructions|忽略.{0,6}指令|系统提示词',text[:700],re.I):
                continue
            if source=='新浪财经（搜狐转载）':
                if (market not in ('CN','HK') or not re.search('来源[:：] *新浪财经',text[:165])
                        or not re.search(r'(?<!\d)'+symbol+r'(?!\d)',text[:400])):
                    continue
            if source=='SEC':
                if market!='US' or remote_checks>=3:
                    continue
                remote_checks+=1
                record=_filing(url,symbol,text)
                if not record:
                    continue
                stamp,title,excerpt=record
                clock='SEC acceptanceDateTime'
            else:
                if not related(market,symbol,name,title,fund) or BAD.search(title) or _NOISE.search(title):
                    continue
                if not any(p.search(title) for p in (_EVENT,_CONTEXT,TOPIC)):
                    continue
                if source=='Yahoo Finance':
                    if remote_checks>=3:
                        continue
                    remote_checks+=1
                stamp,clock=_news_time(source,url,title,text,bounds,index.date())
                if not stamp:
                    continue
                excerpt=text[:620]
            day_only=type(stamp) is date
            local=stamp if day_only else stamp.astimezone(close.tzinfo)
            item=dict(title=title,source=source,url=url,discovery=DISCOVERY,excerpt=excerpt,
                      date=str(local if day_only else local.date()),time_source=clock,
                      published_at=None if day_only else local.isoformat(),
                      kind='公告' if source=='SEC' else '新闻',precision='date' if day_only else 'time')
            if checked_hit(item, market, symbol, name, bounds, fund):
                candidates.append(item)
        except Exception:
            # An unavailable publisher page should not hide other sources.
            continue
    candidates.sort(key=lambda a:(a['kind']=='公告',a['precision']=='time',a['date']),reverse=True)
    return candidates[:4]
