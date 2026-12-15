"""Audited metadata-only correction of already published HK index metrics."""
import copy,hashlib,json,re
from datetime import datetime
from modules.ingestion.market_context import qualify_index_record
from generate_agent_snapshot import atomically_write,immutably_create
from agent_snapshot_health import audit

KIND='unverified_tencent_hk_index_metrics_v1'

def corrected(snapshot,at,original_path,sha):
    result=copy.deepcopy(snapshot);changed=False
    for market in result.get('overview',{}).get('markets',[]):
        if market.get('market')!='HK':continue
        for name in ('major_indices','major_index'):
            rows=market.get(name)
            if rows is None:continue
            new=([qualify_index_record(row) for row in rows] if isinstance(rows,list) else qualify_index_record(rows))
            if new!=rows:market[name]=new;changed=True
    if not changed:return None
    for row in result.get('source_health',[]):
        if row.get('domain')=='market_context_HK':
            row.update(index_volume_quality='unverified',index_turnover_quality='unverified',
                       index_metrics_missing_reason='Tencent HK index metric units unverified; price and breadth qualification remain independent')
    result['snapshot_id']+='-hk-units-r1'
    result.setdefault('data_quality_revisions',[]).append(dict(kind=KIND,corrected_at=at.isoformat(),
        original_path=original_path,original_sha256=sha,prices_modified=False,
        reason='Unverified Tencent HK index volume/turnover and units set null; raw vendor fields retained; no prices or company information rewritten'))
    return result

def repair(repo,day,at):
    output=repo/'agent/v1';path=output/f'history/{day}.json';raw=path.read_bytes();old=json.loads(raw)
    if old.get('archive_date')!=day:raise ValueError('archive date mismatch')
    identity=old['snapshot_id']
    if not re.fullmatch(r'[A-Za-z0-9._-]+',identity):raise ValueError('unsafe snapshot identity')
    original=f'agent/v1/revisions/{day}/{identity}.before-hk-units.json'
    result=corrected(old,at,original,hashlib.sha256(raw).hexdigest())
    if result is None:return []
    # Assert only HK index metrics, their health annotations and revision metadata change.
    a,b=copy.deepcopy(old),copy.deepcopy(result)
    for data in (a,b):
        for key in ('snapshot_id','data_quality_revisions'):data.pop(key,None)
        for market in data.get('overview',{}).get('markets',[]):
            if market.get('market')=='HK':
                for key in ('major_indices','major_index'):market.pop(key,None)
        for row in data.get('source_health',[]):
            if row.get('domain')=='market_context_HK':
                for key in ('index_volume_quality','index_turnover_quality','index_metrics_missing_reason'):row.pop(key,None)
    if a!=b:raise ValueError('unexpected non-metadata change')
    for old_market,new_market in zip(old['overview']['markets'],result['overview']['markets']):
        for key in ('major_indices','major_index'):
            before=old_market.get(key);after=new_market.get(key)
            if not before:continue
            left=before if isinstance(before,list) else [before];right=after if isinstance(after,list) else [after]
            if [[r.get(k) for k in ('symbol','close','change_pct','data_asof')] for r in left]!=[[r.get(k) for k in ('symbol','close','change_pct','data_asof')] for r in right]:raise ValueError('index price changed')
    report=audit(result,output,datetime.fromisoformat(old['generated_at']))
    if report['failures']:raise ValueError('quality audit failed: '+str(report['failures']))
    report.update(audited_at=at.isoformat(),reference_snapshot_time=old['generated_at'])
    immutably_create(repo/original,raw);paths=[original]
    health=output/f'health/{day}.json'
    if health.exists():
        saved=original.replace('.before-hk-units.json','.before-hk-units-health.json')
        immutably_create(repo/saved,health.read_bytes());paths.append(saved)
    def write(p,v):atomically_write(p,(json.dumps(v,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode())
    write(path,result);write(health,report)
    paths.extend([str(path.relative_to(repo)),str(health.relative_to(repo))])
    latest=output/'latest.json'
    if latest.exists() and json.loads(latest.read_bytes()).get('snapshot_id')==identity:
        write(latest,result);paths.append(str(latest.relative_to(repo)))
    return paths
