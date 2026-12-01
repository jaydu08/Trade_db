"""Plain-language, versioned display of existing facts; never changes rule events."""
import math
from datetime import datetime

NAMES={'CYB':'创业板指','CSI300':'沪深300','HSI':'恒生指数','HSTECH':'恒生科技','SPX':'标普500','NDX':'纳斯达克100','SOX':'费城半导体','BTC':'BTC','ETH':'ETH'}
GROUPS={'CYB':'A股','CSI300':'A股','HSI':'港股','HSTECH':'港股','SPX':'美股','NDX':'美股','SOX':'美股','BTC':'加密','ETH':'加密'}
LABELS={'IV90_DOWN':'隐波高位且走势下行','RV90_DOWN':'实际波动高位且走势下行','RSI_BELOW30':'RSI低于30',
        'RSI_RECOVER30':'RSI回升至30上方','DD20_RECOVER_MA20':'深度回撤后收复短期均线','RECOVER_MA200':'收复长期均线',
        'BREAK20_ABOVE_MA200':'长期均线上方出现20日新高','VHSI_GE30_DOWN':'恒指隐波超过30且走势下行',
        'FNG_LE20':'BTC情绪处于极度恐惧区','FNG_RECOVER25':'BTC低位情绪开始回升'}
PRESSURE={'IV90_DOWN','RV90_DOWN','VHSI_GE30_DOWN'}
REPAIR={'RSI_RECOVER30','DD20_RECOVER_MA20','RECOVER_MA200','FNG_RECOVER25'}


def finite(value):return isinstance(value,(int,float)) and not isinstance(value,bool) and math.isfinite(value)


def signal_view(row,price_ok):
    name=row['signal_id'];display=row.get('state');false=[]
    for t in row.get('thresholds',[]):
        a,b=t.get('value'),t.get('threshold')
        if not finite(a) or not finite(b):continue
        operations={'>':a>b,'>=':a>=b,'<':a<b,'<=':a<=b}
        if t.get('operator') in operations and not operations[t['operator']]:false.append(t['metric'])
    partial=display is None and price_ok and bool(false)
    if partial:display=False
    family='pressure' if name in PRESSURE else 'repair' if name in REPAIR else 'breakout' if name=='BREAK20_ABOVE_MA200' else 'context'
    explanation=''
    if partial:explanation='已知条件未满足；其他输入仍缺失，不回补新事件'
    if 'ret_20' in false:explanation='20日收益未下跌，不满足此组合条件'+('；期权数据另待恢复' if partial else '')
    return dict(market=row['market'],signal_id=name,label=LABELS.get(name,row.get('label',name)),family=family,
                state=display,recorded_state=row.get('state'),partial_inputs=partial,explanation=explanation,
                new_event=row.get('new_event') is True and not partial,session_date=row.get('session_date'),
                episode_start=row.get('episode_start'),duration=row.get('episode_duration_bars'),quality=row.get('quality'),
                uncertainty=row.get('event_start_uncertain') is True and display is True)


def build(data):
    rows=[];issues=[];signals=[]
    for m in data.get('markets',[]):
        code=m['market'];f=m.get('features') or {};price_ok=m.get('quality')=='ok' and not data.get('collector_stale')
        own=[signal_view(s,price_ok) for s in data.get('signals',[]) if s.get('market')==code and s.get('signal_id')];signals.extend(own)
        active=[s for s in own if s['state'] is True]
        alt=m.get('iv_atm30') or {}
        alt_ok=code=='CYB' and price_ok and alt.get('quality')=='ok' and alt.get('session_date')==m.get('session_date') and finite(alt.get('value'))
        pressure=any(s['family']=='pressure' for s in active) or (alt_ok and alt.get('pressure_state') is True)
        repair=any(s['family']=='repair' for s in active)
        breakout=any(s['family']=='breakout' for s in active)
        oversold=finite(f.get('rsi_14')) and f['rsi_14']<30
        p,a,b=m.get('price'),f.get('ma_20'),f.get('ma_200')
        if not price_ok or not all(finite(v) for v in (p,a,b)):trend='待更新';trend_code='unknown'
        elif p>=a and p>=b:trend='长短线均偏强';trend_code='strong'
        elif p>=a:trend='短线回升，长线偏弱';trend_code='rebound'
        elif p>=b:trend='短线回调，长线仍偏强';trend_code='pullback'
        else:trend='长短线均偏弱';trend_code='weak'
        if not price_ok:state,tone='价格待更新','muted'
        elif breakout:state,tone='趋势突破','positive'
        elif pressure:state,tone='高波动下行','pressure'
        elif repair:state,tone='出现修复','repair'
        elif oversold:state,tone='下跌超卖','pressure'
        elif trend_code=='rebound':state,tone='短线反弹','repair'
        else:state,tone=trend,('positive' if trend_code=='strong' else 'neutral')
        iv_pressure=any(s['signal_id'] in ('IV90_DOWN','VHSI_GE30_DOWN') for s in active)
        rv_pressure=any(s['signal_id']=='RV90_DOWN' for s in active)
        use_iv=code not in ('HSTECH','SOX') and m.get('iv_quality')=='ok' and price_ok and finite(f.get('iv')) and (not rv_pressure or iv_pressure)
        source={'CYB':'QVIX','CSI300':'QVIX','HSI':'VHSI','SPX':'VIX','NDX':'VXN','BTC':'DVOL','ETH':'DVOL'}.get(code,'RV') if use_iv else 'RV'
        percentile=f.get('iv_percentile_1y') if use_iv else f.get('rv_percentile_1y')
        vol_value=f.get('iv') if use_iv else f.get('rv_20')
        vol_state='历史不足' if not finite(percentile) else '极高' if percentile>=.9 else '偏高' if percentile>=.75 else '常态'
        vol_note='仅自身RV' if code=='SOX' else '自身RV；VHSI仅参考' if code=='HSTECH' else '期权源待恢复，使用自身RV' if not use_iv and m.get('iv_quality') not in ('ok','not_applicable') else '当前压力来自自身RV' if rv_pressure and not use_iv else ''
        if alt_ok and not rv_pressure:
            source='ATM隐波30日';vol_value=alt['value'];percentile=alt.get('percentile_1y')
            vol_state='历史不足' if not finite(percentile) else '极高' if percentile>=.9 else '偏高' if percentile>=.75 else '常态'
            vol_note='ETF期权收盘自算，独立口径'
        if alt_ok and rv_pressure:vol_note='当前压力来自自身RV；新隐波见详情'
        if not price_ok:
            issues.append(dict(market=code,name=NAMES[code],kind='price',status='价格待更新',asof=m.get('session_date'),reason=m.get('missing_reason') or '计算任务待更新'))
        if m.get('iv_applicable',True) and m.get('iv_quality') not in ('ok','not_applicable') and not alt_ok:
            pending=m.get('iv_quality')=='pending'
            paused=(m.get('iv_source') or {}).get('last_error',{}).get('error_type')=='SourceNotUpdating'
            issues.append(dict(market=code,name=NAMES[code],kind='iv',status='等待期权日线' if pending else '期权源停更' if paused else '期权源暂不可用',
                               asof=m.get('iv_last_session'),reason='价格与RV继续更新；不使用旧隐波判断当前信号',
                               source_checked_at=(m.get('iv_source') or {}).get('fetched_at') or (m.get('iv_source') or {}).get('last_attempt_at')))
        if code=='CYB' and not alt_ok and alt:
            issues.append(dict(market=code,name=NAMES[code],kind='iv_atm30',status='自算隐波待更新',asof=(alt.get('feed') or {}).get('latest_valid_session'),reason='未取得当前完整交易日的有效期权组合，继续使用自身RV'))
        rows.append(dict(market=code,name=NAMES[code],group=GROUPS[code],price=p,ret20=f.get('ret_20'),session_date=m.get('session_date'),
                         price_ok=price_ok,trend=trend,trend_code=trend_code,state=state,tone=tone,pressure=pressure,
                         state_basis='新ATM隐波高位且20日下跌' if alt_ok and alt.get('pressure_state') is True else f"RSI {f['rsi_14']:.1f}" if state=='下跌超卖' else '详情 →',
                         volatility=dict(source=source,value=vol_value if price_ok else None,percentile=percentile if price_ok else None,state=vol_state if price_ok else '待更新',note=vol_note),
                         active_signals=[s['signal_id'] for s in active],has_new=any(s['new_event'] for s in own)))
        from .participation import describe
        context=m.get('participation') or {}
        relative=context.get('relative_strength') or {}
        rows[-1]['relative_strength']=(dict(benchmark=relative['benchmark'],value=relative['value'])
            if price_ok and relative.get('quality')=='ok' else None)
        rows[-1]['participation']=describe(context) if price_ok else dict(text='价格待更新',detail='暂不解释参与背景',quality='stale')
    briefs=[]
    for group in ('A股','港股','美股','加密'):
        members=[r for r in rows if r['group']==group and r['price_ok']]
        if not members:briefs.append(dict(group=group,text='数据待更新'));continue
        pressure=[r for r in members if r['pressure']]
        if pressure:text='、'.join(r['name'] for r in pressure)+'高波动下行'
        elif all(r['trend_code']=='rebound' for r in members):text='短线回升，仍未收复长期均线'
        elif all(r['state']=='下跌超卖' for r in members):text='仍在超卖区，尚未确认修复'
        elif any(r['state']=='趋势突破' for r in members):text='、'.join(r['name'] for r in members if r['state']=='趋势突破')+'出现趋势突破'
        elif all(r['trend_code']=='weak' for r in members):text='观察对象长短线仍偏弱'
        elif all(r['trend_code']=='strong' for r in members):text='观察对象长短线均偏强'
        else:text='走势分化，见下方各对象状态'
        briefs.append(dict(group=group,text=text))
    new=[s for s in signals if s['new_event']]
    new.sort(key=lambda s:(s.get('session_date') or '',s['market'],s['signal_id']),reverse=True)
    evaluations=data.get('forward',{}).get('evaluations',[])
    return dict(version='quant-view-2',generated_at=data.get('generated_at'),markets=rows,signals=signals,briefs=briefs,
                new_events=new,issues=issues,price_ready=sum(r['price_ok'] for r in rows),pressure_count=sum(r['pressure'] and r['price_ok'] for r in rows),
                forward_event_count=len({r['event_id'] for r in evaluations}),forward_completed=data.get('forward',{}).get('completed_evaluations',0),
                refresh_recommended=bool(data.get('collector_stale') or any(not r['price_ok'] for r in rows)),
                scope='仅上述九个观察对象，非全市场广度；日级收盘信号，不是实时买卖建议')
