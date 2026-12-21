"""Public Federal Reserve H.15 package backup; streamed XML, no FRED key/proxy."""
import hashlib,io,json,math,zipfile
import xml.etree.ElementTree as ET
from collections import deque
from datetime import date,datetime,timezone,timedelta
from pathlib import Path
import requests

URL='https://www.federalreserve.gov/datadownload/Output.aspx?rel=H15&filetype=zip'
SERIES={'RIFLGFCY02_N.B':('DGS2','美债 2Y','TCMNOM','Y2'),
        'RIFLGFCY10_N.B':('DGS10','美债 10Y','TCMNOM','Y10'),
        'RIFLGFCY10_XII_N.B':('DFII10','美债 10Y 实际利率','TCMII','Y10')}

def expected_observation(now):
    from zoneinfo import ZoneInfo
    local=now.astimezone(ZoneInfo('America/New_York'))
    day=local.date() if (local.hour,local.minute)>=(16,45) else local.date()-timedelta(days=1)
    def nth(y,m,w,n):
        first=date(y,m,1);return first+timedelta(days=(w-first.weekday())%7+7*(n-1))
    def last(y,m,w):
        end=date(y+(m==12),m%12+1,1)-timedelta(days=1);return end-timedelta(days=(end.weekday()-w)%7)
    def observed(y,m,d):
        d=date(y,m,d);return d-timedelta(days=1) if d.weekday()==5 else d+timedelta(days=1) if d.weekday()==6 else d
    while True:
        y=day.year;holidays={observed(y,1,1),nth(y,1,0,3),nth(y,2,0,3),last(y,5,0),observed(y,6,19),
            observed(y,7,4),nth(y,9,0,1),nth(y,10,0,2),observed(y,11,11),nth(y,11,3,4),observed(y,12,25),observed(y+1,1,1)}
        if day.weekday()<5 and day not in holidays:return day
        day-=timedelta(days=1)

def parse_package(raw,now):
    if len(raw)>8_000_000:raise ValueError('H.15 compressed package exceeds 8 MB')
    from zoneinfo import ZoneInfo
    cutoff=now.astimezone(ZoneInfo('America/New_York')).date();result=[];seen=set();active=None;points=deque(maxlen=2);prepared=None
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        info=archive.getinfo('H15_data.xml')
        if info.file_size>100_000_000:raise ValueError('H.15 XML exceeds 100 MB expanded size')
        with archive.open(info) as stream:
            for event,e in ET.iterparse(stream,events=('start','end')):
                tag=e.tag.rsplit('}',1)[-1]
                if event=='start' and tag=='Series':
                    active=e.attrib.copy() if e.get('SERIES_NAME') in SERIES else None;points=deque(maxlen=2)
                    if active:
                        _,_,instrument,maturity=SERIES[active['SERIES_NAME']]
                        if (active.get('FREQ')!='9' or active.get('INSTRUMENT')!=instrument or active.get('MATURITY')!=maturity
                                or active.get('UNIT')!='Percent:_Per_Year' or active.get('UNIT_MULT')!='1'):
                            raise ValueError('H.15 daily series identity/unit mismatch')
                if event=='end' and tag=='Prepared':prepared=e.text
                if event=='end' and tag=='Obs' and active and e.get('OBS_STATUS')=='A':
                    day=date.fromisoformat(e.attrib['TIME_PERIOD']);v=float(e.attrib['OBS_VALUE'])
                    if math.isfinite(v) and -20<v<100 and day<=cutoff:
                        if points and day<=points[-1][0]:raise ValueError('unordered/duplicate H.15 observations')
                        points.append((day,v))
                if event=='end' and tag=='Series':
                    if active and points:
                        sid,name,_,_=SERIES[active['SERIES_NAME']]
                        if sid in seen:raise ValueError('duplicate H.15 daily series')
                        seen.add(sid);day,value=points[-1]
                        result.append(dict(id=sid,name=name,unit='%',group='利率',value=value,asof=str(day),
                            change=round(value-points[-2][1],4) if len(points)>1 else None,change_unit='percentage_points',
                            source='Federal Reserve H.15 official SDMX package',url=URL,official_series=active['SERIES_NAME'],
                            publisher_prepared_raw=prepared,source_checked_at=now.astimezone(timezone.utc).isoformat(),
                            raw_sha256=hashlib.sha256(raw).hexdigest(),
                            source_lifecycle_note='Publisher announces preformatted DDP package retirement 2027-03-31; migrate before then'))
                    active=None;e.clear()
                elif event=='end' and tag=='Obs':e.clear()
    if seen!={'DGS2','DGS10','DFII10'}:raise ValueError('three daily official Treasury yield series required')
    return result

def fetch_official_rates(root=None):
    with requests.get(URL,headers={'User-Agent':'TradeDB-public-data/1.0'},timeout=25,stream=True) as response:
        response.raise_for_status();chunks=[];size=0
        for chunk in response.iter_content(65536):
            size+=len(chunk)
            if size>8_000_000:raise ValueError('H.15 package exceeds bounded download size')
            chunks.append(chunk)
    raw=b''.join(chunks);now=datetime.now(timezone.utc);rows=parse_package(raw,now)
    if root:
        directory=Path(root)/'data/agent_official_rates/raw';directory.mkdir(parents=True,exist_ok=True)
        path=directory/(hashlib.sha256(raw).hexdigest()+'.zip')
        if not path.exists():path.write_bytes(raw)
    return rows

def merge_rates(old,new,old_checked=None):
    """A fresh partial source never refreshes unrelated stale series or regresses dates."""
    result={r['id']:dict(r) for r in old}
    for row in result.values():
        if not row.get('source_checked_at') and old_checked:
            row['source_checked_at']=datetime.fromtimestamp(old_checked,timezone.utc).isoformat()
    for row in new:
        previous=result.get(row['id'])
        if not previous or str(row.get('asof') or '')>=str(previous.get('asof') or ''):result[row['id']]=row
    return list(result.values())

def refresh_rate_snapshot(root):
    from modules.monitor.macro_dashboard import fetch_fred,store_snapshot
    root=Path(root);path=root/'data/macro_dashboard_snapshot.json'
    try:payload=json.loads(path.read_text())
    except (OSError,ValueError):payload={}
    checked=datetime.now(timezone.utc).timestamp()
    try:
        rows=[r for r in fetch_fred() if r['id'] in {'DGS2','DGS10','DFII10'}]
        if len(rows)!=3:raise ValueError('three recovered daily-rate series required')
        checked=datetime.now(timezone.utc).timestamp()
        payload['macro']=merge_rates(payload.get('macro',[]),rows,payload.get('macro_checked_at'))
        payload['macro_checked_at']=checked;payload['refreshed_at']=max(checked,payload.get('refreshed_at',0))
        payload.setdefault('errors',{}).pop('macro',None)
        payload['errors'].pop('official_rates',None)
    except Exception as exc:payload.setdefault('errors',{})['official_rates']=str(exc)[:200]
    return store_snapshot(payload,str(path))
