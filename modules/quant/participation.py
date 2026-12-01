"""Descriptive participation context; independent of signal/backtest/event formulas."""
import json,math
from datetime import datetime,timedelta,timezone
from pathlib import Path
from statistics import median

VERSION='participation-1.0.0'
RELATIVE={'CYB':('CSI300','沪深300'),'HSTECH':('HSI','恒指'),
          'NDX':('SPX','标普500'),'SOX':('NDX','纳指100'),'ETH':('BTC','BTC')}
GROUP={'CYB':'CN','CSI300':'CN','HSI':'HK','HSTECH':'HK','SPX':'US','NDX':'US','SOX':'US'}
LIMITATIONS=['市场广度来自完整行情覆盖池，非Trend候选池、非指数成分股或交易所认证全市场统计',
 '相对强弱为同日期20根完整日线的价格比率收益；股票为交易日，加密为UTC日，不含股息',
 '参与/拥挤为描述性背景，不参与原66条规则、历史胜率或实时事件判定',
 '加密仅币安BTCUSDT/ETHUSDT USDⓈ-M永续及现货；OI增加不证明多头增加',
 '费用合计按UTC日实际结算费率相加，不是实时预测费率或账户实际盈亏']


def number(v):
    try: return float(v) if not isinstance(v,bool) and math.isfinite(float(v)) else None
    except (ValueError,TypeError): return None


def read(path,default=None):
    try: return json.loads(Path(path).read_text())
    except (OSError,ValueError): return default


def relative(prices,benchmark,session,name):
    days=sorted(d for d in prices if d<=session)[-21:]
    result=dict(benchmark=name,window_bars=20,session_date=session,quality='missing',value=None,
                unit='relative return percent',formula='(target_end/target_start)/(benchmark_end/benchmark_start)-1',
                price_adjustment='unadjusted price/index levels; excludes dividends')
    if len(days)!=21 or days[-1]!=session or any(d not in benchmark for d in days):
        return dict(result,missing_reason='21 exact matching completed price sessions required; no compressed calendar or forward fill')
    values=[number(prices[d].get('close')) for d in days]+[number(benchmark[d].get('close')) for d in days]
    if any(v is None or v<=0 for v in values):return dict(result,missing_reason='invalid relative-price input')
    value=(prices[days[-1]]['close']/prices[days[0]]['close'])/(benchmark[days[-1]]['close']/benchmark[days[0]]['close'])-1
    return dict(result,quality='ok',value=value*100,start=days[0],end=days[-1],
                target_sources=sorted({str(prices[d].get('source','unknown')) for d in days}),
                benchmark_sources=sorted({str(benchmark[d].get('source','unknown')) for d in days}))


def breadth(root,group,session,now):
    candidates=[]
    saved=read(Path(root)/f'data/agent_breadth/{group}/{session}.json')
    if saved:candidates.append(saved)
    # Dated context files can contain the previous NY session, so inspect segment dates.
    paths=sorted((Path(root)/'data/agent_market_context').glob('*.json'))[-8:]
    for path in paths:
        payload=read(path,{})
        segment=payload.get('markets',{}).get(group,{})
        if segment.get('session_date')==session and isinstance(segment.get('breadth'),dict):candidates.append(segment['breadth'])
    valid=[]
    for row in candidates:
        counts=[number(row.get(k)) for k in ('advancing','declining','unchanged')]
        if row.get('session_date')!=session or row.get('stale') or row.get('quality') not in ('ok','partial'):continue
        if any(v is None or v<0 or int(v)!=v for v in counts) or sum(counts)<=0:continue
        try:
            stamp=datetime.fromisoformat(row.get('source_checked_at') or row['collected_at'])
            if not stamp.tzinfo or stamp>now:continue
            from .engine import bar_end
            market={'CN':'CYB','HK':'HSI','US':'SPX'}[group]
            if stamp<bar_end(market,session):continue
        except (ValueError,KeyError,TypeError):continue
        count=sum(counts)
        if row.get('covered_count') is not None and count!=row['covered_count']:continue
        valid.append(dict(row,advancing_share=counts[0]/count,observed_total=int(count),
                          scope='market_quote_coverage_pool_not_index_constituents',group=group))
    if valid:return max(valid,key=lambda r:(r['observed_total'],r.get('source_checked_at') or r.get('collected_at') or ''))
    return dict(quality='missing',stale=True,session_date=session,advancing_share=None,
                missing_reason='no qualified same-session saved market breadth; no live scan from webpage')


def turnover(root,group,session,now):
    if group=='US':return dict(quality='not_applicable',value=None,missing_reason='no verified US full-market cash-notional turnover; index volume is not USD turnover')
    from .engine import bar_end
    def usable(r):
        try:
            from .calendar import closed
            if closed(group,datetime.fromisoformat(r['day']).date()):return False
            stamp=datetime.fromisoformat(r['asof'])
            return r.get('market')==group and number(r.get('amount')) and r['amount']>0 and stamp.tzinfo and bar_end('CYB' if group=='CN' else 'HSI',r['day'])<=stamp<=now
        except (KeyError,ValueError,TypeError):return False
    records=[r for r in read(Path(root)/'data/market_activity_stock.json',[]) if usable(r)]
    current=next((r for r in records if r.get('day')==session),None)
    if not current:return dict(quality='missing',value=None,session_date=session,missing_reason='no completed same-session coverage-pool turnover')
    past=sorted((r for r in records if r['day']<session and r.get('source')==current.get('source') and r.get('unit')==current.get('unit')
                 and current.get('quotes',0)>0 and abs(r.get('quotes',0)/current['quotes']-1)<=.15),key=lambda r:r['day'])[-20:]
    baseline=median(r['amount'] for r in past) if len(past)>=10 else None
    return dict(quality='ok' if baseline else 'insufficient_history',session_date=session,value=current['amount'],
                unit=current.get('unit'),source=current.get('source'),observed_at=current.get('asof'),quotes=current.get('quotes'),
                baseline_median=baseline,ratio=current['amount']/baseline if baseline else None,history_count=len(past),
                window='up to previous 20 completed sessions; minimum 10; same source and quote-count difference <=15%',
                missing_reason=None if baseline else 'fewer than 10 comparable prior observations',
                scope='full quote coverage pool; not certified exchange totals')


def crypto_metrics(coin,session,oi,funding,klines,now):
    start=datetime.fromisoformat(session).replace(tzinfo=timezone.utc);end=start+timedelta(days=1)
    a,b=int(start.timestamp()*1000),int(end.timestamp()*1000)
    if end>now:raise ValueError('unfinished UTC day')
    symbol=coin+'USDT';result=dict(symbol=symbol,session_date=session,start=start.isoformat(),end=end.isoformat(),
        scope='Binance USDT spot and USD-M linear perpetual only',oi_quantity_unit=coin,oi_value_unit='USDT',
        quality='partial',missing_reasons=[],oi_change_24h=None,funding_24h=None,spot_volume_ratio=None)
    points={int(r['timestamp']):r for r in oi if r.get('symbol')==symbol and int(r['timestamp'])<=int(now.timestamp()*1000)}
    first,last=points.get(a),points.get(b)
    if first and last and all(number(v.get(k)) is not None and float(v[k])>0 for v in (first,last) for k in ('sumOpenInterest','sumOpenInterestValue')):
        result.update(oi_quantity_start=float(first['sumOpenInterest']),oi_quantity_end=float(last['sumOpenInterest']),
            oi_change_24h=float(last['sumOpenInterest'])/float(first['sumOpenInterest'])-1,
            oi_notional_start=float(first['sumOpenInterestValue']),oi_notional_end=float(last['sumOpenInterestValue']),
            oi_notional_change_24h=float(last['sumOpenInterestValue'])/float(first['sumOpenInterestValue'])-1,
            oi_observed_at=end.isoformat())
    else:result['missing_reasons'].append('missing exact UTC-boundary OI quantities/values')
    payments=sorted((r for r in funding if r.get('symbol')==symbol and a<=int(r['fundingTime'])<b),key=lambda r:int(r['fundingTime']))
    stamps=[int(r['fundingTime']) for r in payments]
    if (stamps and len(stamps)==len(set((t+500)//1000 for t in stamps)) and 0<=stamps[0]-a<=1000 and stamps[-1]>=b-8*3600000-1000
            and max([y-x for x,y in zip(stamps,stamps[1:])]+[0])<=8*3600000+1000
            and all(number(r.get('fundingRate')) is not None for r in payments)):
        result.update(funding_24h=sum(float(r['fundingRate']) for r in payments),funding_count=len(payments),
                      funding_payments=[dict(at=datetime.fromtimestamp(int(r['fundingTime'])/1000,timezone.utc).isoformat(),rate=float(r['fundingRate'])) for r in payments])
    else:result['missing_reasons'].append('incomplete/duplicate actual funding settlement observations')
    completed={int(r[0]):r for r in klines if int(r[6])<int(now.timestamp()*1000) and number(r[7]) is not None and float(r[7])>=0}
    history=[completed.get(a-i*86400000) for i in range(1,21)]
    today=completed.get(a)
    if today and all(r is not None for r in history):
        base=median(float(r[7]) for r in history)
        if base>0:result.update(spot_quote_volume=float(today[7]),spot_volume_baseline=base,
                               spot_volume_ratio=float(today[7])/base,spot_volume_unit='USDT',spot_volume_history_days=20)
    if result['spot_volume_ratio'] is None:result['missing_reasons'].append('21 exact completed UTC spot quote-volume days required')
    if not result['missing_reasons']:result['quality']='ok'
    return result


def collect(store,now,force=False):
    from .engine import expected_session
    from .sources import response
    from .runtime import atomic
    path=store.root/'participation_inputs.json';cache=read(path,dict(crypto={},equity_proxy={}))
    for coin in ('BTC','ETH'):
        session=str(expected_session(coin,now));old=cache.setdefault('crypto',{}).get(coin,{})
        age=(now-datetime.fromisoformat(old['checked_at'])).total_seconds() if old.get('checked_at') else 1e10
        if not force and old.get('session_date')==session and (old.get('quality')=='ok' or age<3600):continue
        start=datetime.fromisoformat(session).replace(tzinfo=timezone.utc);a=int(start.timestamp()*1000);b=a+86400000
        refs=[];errors=[]
        def get(url,params):
            try:
                r,meta=response(store,'Participation-'+coin,url,params);refs.append(dict(meta,params=params));data=r.json()
                if not isinstance(data,list):raise ValueError('market response is not an array')
                return data
            except Exception as exc:errors.append(str(exc)[:160]);return []
        oi=get('https://fapi.binance.com/futures/data/openInterestHist',dict(symbol=coin+'USDT',period='1h',startTime=a,endTime=b,limit=50))
        funding=get('https://fapi.binance.com/fapi/v1/fundingRate',dict(symbol=coin+'USDT',startTime=a,endTime=b-1,limit=100))
        klines=get('https://api.binance.com/api/v3/klines',dict(symbol=coin+'USDT',interval='1d',endTime=b-1,limit=21))
        try:current=crypto_metrics(coin,session,oi,funding,klines,now)
        except Exception as exc:current=dict(quality='missing',session_date=session,missing_reasons=[str(exc)[:160]])
        cache['crypto'][coin]=dict(current,checked_at=datetime.now(timezone.utc).isoformat(),source_records=refs,fetch_errors=errors)
    session=str(expected_session('SPX',now))
    for symbol in ('RSP','SPY'):
        old=cache.setdefault('equity_proxy',{}).get(symbol,{})
        age=(now-datetime.fromisoformat(old['checked_at'])).total_seconds() if old.get('checked_at') else 1e10
        if not force and old.get('session_date')==session and (old.get('quality')=='ok' or age<3600):continue
        try:
            r,meta=response(store,'Participation-'+symbol,'https://query1.finance.yahoo.com/v8/finance/chart/'+symbol,dict(range='3mo',interval='1d'))
            data=r.json()['chart']['result'][0];identity=data['meta']
            if identity.get('symbol')!=symbol or identity.get('currency')!='USD' or identity.get('exchangeTimezoneName')!='America/New_York' or identity.get('instrumentType')!='ETF':raise ValueError('ETF identity mismatch')
            values=data['indicators']['adjclose'][0]['adjclose']
            from zoneinfo import ZoneInfo
            bars={datetime.fromtimestamp(t,ZoneInfo('America/New_York')).date().isoformat():dict(close=float(v),source='Yahoo adjusted '+symbol)
                  for t,v in zip(data['timestamp'],values) if number(v) is not None and v>0 and datetime.fromtimestamp(t,ZoneInfo('America/New_York')).date().isoformat()<=session}
            cache['equity_proxy'][symbol]=dict(quality='ok' if session in bars else 'stale',session_date=session,bars=bars,source_record=meta,
                price_adjustment='Yahoo adjusted close (split/dividend adjusted); ETF proxy, not index constituent breadth',checked_at=datetime.now(timezone.utc).isoformat())
        except Exception as exc:cache['equity_proxy'][symbol]=dict(quality='missing',session_date=session,checked_at=datetime.now(timezone.utc).isoformat(),missing_reason=str(exc)[:160])
    atomic(path,cache)
    return cache


def enrich(store,result,root,now):
    inputs=read(store.root/'participation_inputs.json',{})
    frames={m:store.series(m,'price') for m in [r['market'] for r in result['markets']]}
    qualities={m['market']:m.get('quality') for m in result['markets']}
    for market in result['markets']:
        code=market['market'];session=market.get('session_date')
        if not session:continue
        context=dict(version=VERSION,session_date=session,relative_strength=None,limitations=LIMITATIONS)
        if code in RELATIVE:
            benchmark,name=RELATIVE[code];context['relative_strength']=relative(frames[code],frames[benchmark],session,name)
            if market.get('quality')!='ok' or qualities.get(benchmark)!='ok':context['relative_strength'].update(quality='stale',value=None,missing_reason='target or benchmark price quality not ok')
        if code in GROUP:
            context['constituents']=dict(above_ma20_share=None,quality='missing',missing_reason='no verified dated index constituent membership and full constituent price history; market pool is not substituted')
            group=GROUP[code];context.update(market_breadth=breadth(root,group,session,now),turnover=turnover(root,group,session,now))
            if code=='SPX':
                proxies=inputs.get('equity_proxy',{});a,b=proxies.get('RSP',{}),proxies.get('SPY',{})
                eq=relative(a.get('bars',{}),b.get('bars',{}),session,'SPY')
                eq.update(name='RSP/SPY等权相对强弱代理',scope='ETF total-return proxy; not S&P 500 constituent breadth',
                          price_adjustment='Yahoo split/dividend adjusted ETF close',source_records=[v['source_record'] for v in (a,b) if v.get('source_record')])
                context['equal_weight_proxy']=eq
        else:
            crypto=inputs.get('crypto',{}).get(code,{})
            context['crypto']=crypto if crypto.get('session_date')==session else dict(quality='missing',session_date=session,missing_reasons=['no same completed UTC day derivatives/spot context'])
        market['participation']=context
    result['participation_version']=VERSION
    return result


def describe(context):
    """At most one main line and one supporting line; numbers stay in the drawer."""
    if context.get('quality')=='stale':return dict(text='参与背景待更新',detail='',quality='stale')
    breadth=context.get('market_breadth',{});crypto=context.get('crypto',{});parts=[]
    if crypto:
        oi=number(crypto.get('oi_change_24h'));funding=number(crypto.get('funding_24h'));volume=number(crypto.get('spot_volume_ratio'))
        if oi is not None:parts.append('持仓扩张' if oi>=.05 else '持仓收缩' if oi<=-.05 else '持仓平稳')
        if funding is not None:parts.append('正费率偏高' if funding>=.0006 else '负费率偏深' if funding<=-.0006 else '费率温和')
        if not parts:return dict(text='衍生品数据待补',detail='按完整UTC日',quality='missing')
        detail=f'现货成交{volume:.1f}×' if volume is not None else '现货成交对比待补'
        return dict(text=' · '.join(parts),detail=detail,quality=crypto.get('quality','partial'))
    share=number(breadth.get('advancing_share'))
    if share is not None:parts.append(f'覆盖池上涨{share:.0%}')
    ratio=number(context.get('turnover',{}).get('ratio'))
    if ratio is not None:parts.append(f'成交{ratio:.1f}×')
    eq=context.get('equal_weight_proxy',{});value=number(eq.get('value')) if eq.get('quality')=='ok' else None
    if value is not None:parts.append('等权偏弱' if value<-.5 else '等权占优' if value>.5 else '等权接近')
    return dict(text=parts[0] if parts else '参与度待补',detail=' · '.join(parts[1:]) if len(parts)>1 else '市场覆盖池，非指数成分股',quality='ok' if parts else 'missing')
