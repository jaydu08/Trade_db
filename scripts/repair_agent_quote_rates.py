"""Explicit same-day metrics/rates supplement; never reranks or changes stock prices."""
import copy,hashlib,json
from datetime import datetime
from generate_agent_snapshot import atomically_write,immutably_create,macro_snapshot
from agent_market_scan import validate_quote
from agent_quote_metrics import quote_metrics
from agent_snapshot_health import audit

KIND='same_session_quote_and_official_rates_v1'
RATE_IDS={'DGS2','DGS10','DFII10'}
LISTS=('stocks_up','stocks_down','relative_strong','relative_weak')

def supplement(old,quotes,rates,now):
    day=old['archive_date']
    if day!=str(now.date()):raise ValueError('live quote supplementation must match archive day')
    result=copy.deepcopy(old);filled=0;missing=[]
    for container in ('anomalies','market_anomalies'):
        for key in LISTS:
            for row in result.get(container,{}).get(key,[]):
                market=row.get('market')
                if market not in ('CN','HK') or row.get('amount') is not None:continue
                quote=quotes.get(market,{}).get(row['symbol'])
                parsed,reason=validate_quote(market,now.date(),quote,now)
                if parsed and abs(parsed[0]-row['price'])<=max(.00001,row['price']*.00001):
                    metrics=quote_metrics(market,quote,parsed[2].isoformat(),now.isoformat())
                    row.update(metrics);filled+=metrics['amount'] is not None
                else:
                    reason=reason or 'same_session_price_conflict'
                    row.update(amount_quality='missing',amount_missing_reason=reason)
                if row.get('amount') is None:missing.append((market,row['symbol'],row.get('amount_missing_reason')))
    if {r['id'] for r in rates}!=RATE_IDS:raise ValueError('three official interest observations required')
    before={r['id']:r for r in result['overview']['macro']}
    for row in rates:
        if not row.get('official_series') or not row.get('raw_sha256'):raise ValueError('missing official rate provenance')
        if row['observed_at']<before[row['id']]['observed_at']:raise ValueError('rate observation would regress')
    result['overview']['macro']=[next((r for r in rates if r['id']==oldrow['id']),oldrow) for oldrow in result['overview']['macro']]
    count=sum(bool(r.get('stale')) for r in result['overview']['macro'])
    for health in result.get('source_health',[]):
        if health.get('domain')=='macro':
            activity_stale=any(r.get('stale') for r in result['overview'].get('crypto_activity',{}).values())
            health.update(stale_indicator_count=count,observation_stale=bool(count) or activity_stale,
                          stale=bool(health.get('collection_stale')) or bool(count) or activity_stale,
                          rates_source_checked_at=max(r['source_checked_at'] for r in rates))
    # Prove original ranks, symbols, prices and price observation clocks are untouched.
    a,b=copy.deepcopy(old),copy.deepcopy(result)
    for data in (a,b):
        for container in ('anomalies','market_anomalies'):
            for key in LISTS:
                for row in data.get(container,{}).get(key,[]):
                    for field in list(row):
                        if field.startswith('amount') or field in ('volume','turnover_rate'):row.pop(field)
        data['overview']['macro']=[r for r in data['overview']['macro'] if r['id'] not in RATE_IDS]
        data['source_health']=[r for r in data['source_health'] if r.get('domain')!='macro']
    if a!=b:raise ValueError('unexpected price/ranking/unrelated change')
    return result,dict(metric_rows_filled=filled,remaining_nulls=sorted(set(missing)))

def repair(root,repo,day,now,quotes):
    out=repo/'agent/v1';path=out/f'history/{day}.json';raw=path.read_bytes();old=json.loads(raw)
    if any(r.get('kind')==KIND for r in old.get('data_quality_revisions',[])):return [],{}
    rates=[r for r in macro_snapshot(root,now)[0] if r['id'] in RATE_IDS]
    result,stats=supplement(old,quotes,rates,now)
    original=f'agent/v1/revisions/{day}/{old["snapshot_id"]}.before-quote-rates.json'
    saved_health=original.replace('.before-quote-rates.json','.before-quote-rates-health.json')
    result['snapshot_id']+='-quote-rates-r1'
    result.setdefault('data_quality_revisions',[]).append(dict(kind=KIND,corrected_at=now.isoformat(),
        original_path=original,original_health_path=saved_health,original_sha256=hashlib.sha256(raw).hexdigest(),
        stock_prices_modified=False,ranks_modified=False,scope='same-day stock amount/volume and three official yield observations only',
        original_generated_at=old['generated_at'],**stats))
    report=audit(result,out,datetime.fromisoformat(old['generated_at']))
    if report['failures']:raise ValueError('supplement audit failed: '+str(report['failures']))
    report.update(audited_at=now.isoformat(),reference_snapshot_time=old['generated_at'])
    immutably_create(repo/original,raw);health=out/f'health/{day}.json';immutably_create(repo/saved_health,health.read_bytes())
    def write(p,d):atomically_write(p,(json.dumps(d,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode())
    write(path,result);write(health,report);paths=[str(p.relative_to(repo)) for p in (path,health,repo/original,repo/saved_health)]
    latest=out/'latest.json'
    if latest.exists() and json.loads(latest.read_bytes())['snapshot_id']==old['snapshot_id']:write(latest,result);paths.append('agent/v1/latest.json')
    return paths,stats
