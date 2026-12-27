"""Dated event leads for archived picks. Never infer price causality.

The HTTP handler only reads a local sidecar. Search and Flash are optional scheduled
jobs. No credentials, network calls or side effects on the page read path.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from html import unescape
import json
import logging
import os
from pathlib import Path
import re
import tempfile
from urllib.parse import urlsplit
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo

from modules.market_sessions import HK_HALF_DAYS, archive_trading_day, us_close_at, us_ticker

LOG = logging.getLogger(__name__)
DIRECTORY = Path(__file__).resolve().parents[2] / 'data' / 'daily_catalysts'
LOOKBACK_DAYS = 5
CHINA = ZoneInfo('Asia/Shanghai')
MARKETS = ('CN', 'HK', 'US')


def window(market, archive):
    """Five local calendar dates through the session close, including half days."""
    if market not in MARKETS:
        raise ValueError('invalid market')
    day = archive_trading_day(market, date.fromisoformat(str(archive)))
    if not day:
        raise ValueError('no trading session')
    if market == 'US':
        close = us_close_at(day)
    else:
        hour = 15 if market == 'CN' else (12 if day in HK_HALF_DAYS else 16)
        close = datetime.combine(day, datetime.min.time(), CHINA).replace(hour=hour)
    return close.replace(hour=0) - timedelta(days=LOOKBACK_DAYS - 1), close


def _symbol(market, row):
    raw = str(row.get('raw_symbol') or row.get('symbol') or '').strip().upper()
    if market == 'US':
        raw = us_ticker(raw)
    pattern = {'CN': r'[0-9]{6}', 'HK': r'[0-9]{5}', 'US': r'[A-Z][A-Z0-9.-]{0,12}'}[market]
    return raw if re.fullmatch(pattern, raw) else ''


def _fetch(url, **params):
    import requests
    response = requests.get(url, params=params, timeout=(3, 6), headers={'User-Agent': 'Mozilla/5.0'})
    response.raise_for_status()
    return response.content


def _announcements(market, symbol):
    kind = 'A' if market == 'CN' else 'H'
    payload = json.loads(_fetch('https://np-anotice-stock.eastmoney.com/api/security/ann',
                                sr=-1, page_size=20, page_index=1, ann_type=kind,
                                client_source='web', stock_list=symbol))
    for item in payload['data']['list'] or []:
        if not any(code.get('stock_code') == symbol and
                   kind in str(code.get('ann_type')).split(',') for code in item.get('codes', [])):
            continue
        code = str(item.get('art_code') or '')
        if not re.fullmatch(r'AN[0-9]{12,24}', code):
            continue
        try:
            stamp = datetime.strptime(str(item['display_time'])[:19], '%Y-%m-%d %H:%M:%S')
        except (ValueError, KeyError):
            continue
        yield (item.get('title_ch') or item.get('title'), stamp.replace(tzinfo=CHINA),
               f'https://pdf.dfcfw.com/pdf/H2_{code}_1.pdf', '东方财富公告', '公告')


def _sina(symbol):
    prefix = {'6': 'sh', '0': 'sz', '3': 'sz', '9': 'bj', '4': 'bj', '8': 'bj'}.get(symbol[0])
    if not prefix:
        return
    html = _fetch('https://vip.stock.finance.sina.com.cn/corp/go.php/vCB_AllNewsStock/'
                  f'symbol/{prefix}{symbol}.phtml').decode('gb18030', errors='replace')
    pattern = (r'(\d{4}-\d\d-\d\d)\s+(\d\d:\d\d)\s+'
               r"""<a\b[^>]*?href=['"]([^'"]+)['"][^>]*>([^<]+)</a>""")
    for day, clock, url, title in re.findall(pattern, unescape(html), re.I):
        try:
            stamp = datetime.fromisoformat(day + 'T' + clock).replace(tzinfo=CHINA)
        except ValueError:
            continue
        yield title, stamp, url, '新浪财经', '新闻'


def _yahoo(symbol):
    data = _fetch('https://feeds.finance.yahoo.com/rss/2.0/headline',
                  s=symbol, region='US', lang='en-US')
    channel = ET.fromstring(data).find('channel')
    if channel is None or channel.findtext('title') != f'Yahoo! Finance: {symbol} News':
        return
    for item in channel.findall('item'):
        try:
            stamp = parsedate_to_datetime(item.findtext('pubDate', ''))
        except (TypeError, ValueError, OverflowError):
            continue
        yield item.findtext('title'), stamp, item.findtext('link'), 'Yahoo Finance', '新闻'


def _sina_hk(symbol, close):
    for page in range(1, 4):
        path = (f'news/{symbol}' if page == 1 else f'go/CompanyNews/page/{page}/code/{symbol}')
        data = _fetch(f'https://stock.finance.sina.com.cn/hkstock/{path}.html').decode(
            'gb18030', errors='replace')
        stamps = []
        pattern = (r'<li><a target="_blank" href="([^"]+)" title="([^"]+)">.*?</a>'
                   r'\s*<span class="rt">([^<]+)</span>')
        for url, title, value in re.findall(pattern, data):
            try:
                stamp = datetime.strptime(value, '%Y-%m-%d %H:%M:%S').replace(tzinfo=CHINA)
            except ValueError:
                continue
            stamps.append(stamp)
            yield unescape(title), stamp, unescape(url), '新浪财经', '新闻'
        if not stamps or min(stamps) < close - timedelta(days=1):
            break


# A quote, turnover figure or technical commentary alone never qualifies.
_EVENT = re.compile(
    r'收购|出售|购买.*股权|合并|重组|股权转让|增持|减持|回购|发行|增发|配售|定增|'
    r'业绩|财报|净利润|盈利预告|亏损预告|营收|分红|派息|重大合同|中标|签约|签署|'
    r'战略合作|携手|达成合作|订单|获批|获准|注册证|投产|量产|交付|发布新|推出|接入|'
    r'诉讼|被罚|处罚|立案|监管函|停牌|复牌|新任|辞任|授予|授出|风险提示|异常波动公告|'
    r'\b(?:earnings|revenue|guidance|acquires?|acquisition|merger|dividend|buyback|'
    r'offerings?|deal|contracts?|orders?|approval|launch(?:es|ed)?|deployments?|'
    r'partnership|collaborat\w*|ruling|lawsuit|investigation|announces?|'
    r'raises|cuts|invests|expands|purchases?|sells|buys|proposal)\b', re.I)
_CONTEXT = re.compile(r'供不应求|供应反制|供应缺口|出席.{2,36}研讨会|上调目标价|下调目标价|上调评级|下调评级|首选股')
_NOISE = re.compile(
    r'法律意见|会议决议|会议通知|交易所问询回复附件|月报表|翌日披露|合规性|验资报告|'
    r'管理办法|核查意见|股东大会|董事会会议|制度修订|重仓该股|维权征集|'
    r'\b(?:should you|how to play|underperforming|stocks to buy|stock market today)\b', re.I)
_HOSTS = {
    '新浪财经': {'finance.sina.com.cn', 'stock.finance.sina.com.cn', 'cj.sina.cn',
                't.cj.sina.cn', 'wap.cj.sina.cn'},
    '东方财富公告': {'pdf.dfcfw.com'},
    'Yahoo Finance': {'finance.yahoo.com'},
}


def _matches(title, symbol, name, market):
    if market != 'US':
        name = re.sub(r'-(W|B|SW|S|WR)$', '', name.upper())
        return bool((len(name) >= 2 and name in title.upper()) or
                    re.search(r'(?<!\d)' + re.escape(symbol) + r'(?!\d)', title))
    if len(symbol) >= 2 and re.search(r'(?<![\w.])' + re.escape(symbol) + r'(?!\w)', title):
        return True
    name = re.split(r'[,，]|\s+(?:Inc\.?|Corp\.?|Limited|Ltd\.?)\b|控股', name, flags=re.I)[0]
    return (len(name) >= 4 and name.casefold() not in {'strategy', 'target', 'block', 'unity'}
            and bool(re.search(r'\b' + re.escape(name) + r'\b', title, re.I)))


def _candidate(raw, market, symbol, name, bounds):
    title, stamp, url, source, kind = raw
    start, close = bounds
    if not stamp.tzinfo or not start <= stamp <= close or not symbol:
        return
    title = ' '.join(str(title or '').split())
    if not 5 <= len(title) <= 260 or _NOISE.search(title) or re.search(r'(?<![a-z0-9])ETF(?![a-z0-9])',title,re.I):
        return
    if not isinstance(url, str) or len(url) > 1000 or re.search(r'[\s\\]', url):
        return
    parsed = urlsplit(url)
    if parsed.scheme != 'https' or parsed.netloc not in _HOSTS.get(source, ()) or not parsed.path:
        return
    if kind == '公告':
        if market == 'US' or source != '东方财富公告' or not re.fullmatch(
                r'/pdf/H2_AN[0-9]{12,24}_1\.pdf', parsed.path):
            return
    elif (kind != '新闻' or source != ('Yahoo Finance' if market == 'US' else '新浪财经')
          or not _matches(title, symbol, name, market)):
        return
    material = bool(_EVENT.search(title))
    if not material and not _CONTEXT.search(title):
        return
    stamp = stamp.astimezone(close.tzinfo)
    event = dict(title=title, source=source, url=url, kind=kind, published_at=stamp.isoformat(),
                 date=stamp.date().isoformat())
    priority = (material, kind == '公告', not re.search(r'[?？]', title), stamp)
    return priority, event


def collect(board):
    market = board['market']
    bounds = window(market, board['date'])

    def load(row):
        symbol = _symbol(market, row)
        name = str(row.get('name') or '').strip()
        if not symbol:
            return '', None
        streams = [_yahoo(symbol)] if market == 'US' else [
            _announcements(market, symbol),
            _sina(symbol) if market == 'CN' else _sina_hk(symbol, bounds[1])]
        candidates = []
        for stream in streams:
            try:
                for raw in stream:
                    result = _candidate(raw, market, symbol, name, bounds)
                    if result:
                        candidates.append(result)
            except Exception as exc:
                LOG.warning('%s %s %s unavailable (%s)', market, symbol, stream.__name__,
                            type(exc).__name__)
        if not candidates:
            return symbol, None
        event = max(candidates, key=lambda pair: pair[0])[1]
        return symbol, dict(event, symbol=symbol, name=name)

    with ThreadPoolExecutor(max_workers=3) as pool:
        events = {key: event for key, event in pool.map(load, board['items']) if event}
    return dict(market=market, date=str(board['date']), events=events,
                checked_at=datetime.now(timezone.utc).isoformat())


def _path(market, day):
    if market not in MARKETS:
        raise ValueError('invalid market')
    return DIRECTORY / f'{market}_{date.fromisoformat(str(day))}.json'


def _read(market, day):
    try:
        data = json.loads(_path(market, day).read_text(encoding='utf-8'))
        if (isinstance(data, dict) and data.get('market') == market
                and data.get('date') == str(day) and isinstance(data.get('events'), dict)):
            return data['events']
    except (OSError, ValueError):
        pass
    return {}


def attach_daily_catalysts(board, *, events=None):
    """No remote requests or DB writes, including on a cache miss."""
    market, day = board.get('market'), board.get('date')
    try:
        bounds = window(market, day)
        if events is None:
            events = _read(market, day)
    except (ValueError, TypeError):
        events = {}
    items = []
    for row in board.get('items', []):
        result = None
        if events:
            sym = _symbol(market, row)
            name = str(row.get('name') or '').strip()
            item = events.get(sym)
            if isinstance(item, dict) and item.get('symbol') == sym and item.get('name') == name:
                try:
                    from modules.monitor.catalyst_evidence import DISCOVERY, clean_summary, read_event
                    if item.get('discovery') == DISCOVERY:
                        hit = read_event(item, market, sym, name, bounds)
                        if hit:
                            result = (None, hit)
                    else:
                        raw = (item['title'], datetime.fromisoformat(item['published_at']),
                               item['url'], item['source'], item['kind'])
                        result = _candidate(raw, market, sym, name, bounds)
                        if result:
                            summary = clean_summary(item.get('summary_zh'), item['title'])
                            if summary:
                                result[1]['summary_zh'] = summary
                except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
                    pass
        items.append(dict(row, catalyst_event=result[1] if result else None))
    return dict(board, items=items)


def needs_context(event):
    return event.get('kind') == '新闻' and bool(re.search('[?？]', event['title']))


def refresh(board, provider=None):
    """Retain verified leads on upstream timeouts. Replace the sidecar atomically."""
    data = collect(board)
    market, day = data['market'], data['date']
    saved = _read(market,day)
    for row in attach_daily_catalysts(board)['items']:
        if not row['catalyst_event']:
            continue
        sym = _symbol(market, row)
        current = data['events'].get(sym)
        prior = saved.get(sym)
        if prior and (not current or (needs_context(current) and not needs_context(prior))
                      or (current['url'], current['title']) == (prior['url'], prior['title'])):
            data['events'][sym] = prior
    if provider is not None:
        from modules.monitor.catalyst_search import enrich
        enrich(board, data, provider)
    DIRECTORY.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix='.daily-', dir=DIRECTORY)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(data, handle, ensure_ascii=False)
        os.replace(tmp, _path(market, day))
    finally:
        Path(tmp).unlink(missing_ok=True)
    return data
