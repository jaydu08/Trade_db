"""Additional listing evidence for the broad board, including non-trading names."""
import csv
import io
import re
import time

import requests

HK_LIST='https://www.hkex.com.hk/eng/services/trading/securities/securitieslists/ListOfSecurities.xlsx'
US_LIST='https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt'
CN_LIST='https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData'


def hk_equities(records):
    seen=set()
    for row in records:
        s,name,category,sub,_,isin=row[:6]
        if category!='Equity' or re.search(r'\b(?:RTS|RIGHTS?)$',str(name),re.I) or not re.fullmatch(r'[0-7][0-9]{4}',str(s)):
            continue
        if isin and isin in seen:
            continue
        if isin:
            seen.add(isin)
        yield s,dict(venue='HKEX',name=name,kind='stock',listing='HKEX')


def pending_issue(name):
    return bool(re.search(r'\bwhen[ -]issued\b',name or '',re.I))


def us_equities(records):
    exchanges={'A':'AMEX','N':'NYSE','P':'NYSE Arca','Q':'NASDAQ','Z':'CBOE','V':'IEX'}
    for r in records:
        s,name=r['Symbol'],r['Security Name']
        venue=exchanges.get(r['Listing Exchange'])
        if (not venue or pending_issue(name) or r['ETF']!='N' or r['Test Issue']!='N' or
            not re.fullmatch(r'[A-Z]{1,5}(?:[.][AB])?',s or '') or
            not re.search(r'common (?:stock|shares)|ordinary shares|American Depositary',name,re.I) or
            re.search(r'\b(?:warrants?|units?|rights?|fund|preferred|notes|debentures?|trust certificates|ETN|ETF)\b',name,re.I)):
            continue
        yield s,dict(venue=venue,name=name,kind='dr' if 'American Depositary' in name else 'stock',
                     listing='Nasdaq Trader')


def listed(m, pending=None):
    if m=='HK':
        import openpyxl
        r=requests.get(HK_LIST,timeout=(4,18))
        r.raise_for_status()
        sheet=openpyxl.load_workbook(io.BytesIO(r.content),read_only=True).active
        sheet.reset_dimensions()
        rows=dict(hk_equities(sheet.iter_rows(max_col=6,values_only=True)))
    elif m=='US':
        r=requests.get(US_LIST,timeout=(4,18))
        r.raise_for_status()
        records=list(csv.DictReader(io.StringIO(r.text),delimiter='|'))
        if pending is not None:
            pending.update(t['Symbol'] for t in records if pending_issue(t.get('Security Name')))
        rows=dict(us_equities(records))
    else:
        rows={}
        with requests.Session() as client:
            for page in range(1,76):
                r=client.get(CN_LIST,params=dict(node='hs_a',sort='symbol',asc=1,num=100,page=page),
                             timeout=(4,9))
                r.raise_for_status()
                data=r.json()
                for x in data:
                    code=x['symbol']
                    if re.fullmatch(r'bj92\d{4}|sh(?:60|68)\d{4}|sz(?:00|30)\d{4}',code):
                        rows[code[2:]]=dict(name=x['name'],venue={'bj':'BSE','sh':'SSE','sz':'SZSE'}[code[:2]],
                                           listing='Sina',kind='stock')
                if len(data)<100:
                    break
                time.sleep(.45)
    if len(rows)<{'CN':5100,'US':3700,'HK':2450}[m]:
        raise ValueError('partial supplemental list')
    return rows


def remove_pending(rows,pending):
    # Nasdaq display names can retain the old WI suffix after regular trading starts.
    for s in pending:
        if not rows.get(s,{}).get('day'):
            rows.pop(s,None)


def supplement(m,rows):
    pending=set()
    extra=listed(m,pending)
    remove_pending(rows,pending)
    if m in ('US','HK'):
        # The exchange file includes suspended shares, but also closed-end funds.
        # Verify the specific listings without matching names or alternate venues.
        from scripts.rotation_universe import MARKETS,COLUMNS,instrument
        wanted={v['venue']+':'+(str(int(k)) if m=='HK' else k):k
                for k,v in extra.items() if k not in rows}
        verified={}
        for i in range(0,len(wanted),200):
            tickers=list(wanted)[i:i+200]
            reply=requests.post('https://scanner.tradingview.com/'+MARKETS[m]+'/scan',
                json={'columns':COLUMNS,'symbols':{'tickers':tickers}},timeout=(4,12))
            reply.raise_for_status()
            for x in reply.json()['data']:
                if x['s'] not in wanted:
                    continue
                key=wanted[x['s']]
                item=instrument(m,x)
                if item and item[0]==key:
                    verified[key]=dict(item[1],listing=extra[key]['listing'])
                else:
                    extra.pop(key,None)
        if m=='US':
            extra=verified
        else:
            extra.update(verified)
    for s,r in extra.items():
        if s not in rows:
            rows[s]=r
        elif m=='CN':
            rows[s]['name']=r['name']


def fill_cn(rows):
    from scripts.rotation_universe import ROOT, BASE, read, write, st, datetime
    from modules.ingestion.listed_sectors import _local_metadata
    local,sub,_=_local_metadata(ROOT/'data/meta.db','CN',st.endpoint('CN',datetime.now(st.BJT)))
    cache=BASE/'CN'/'industry-cache.json'
    out=read(cache)
    failures=0
    for s,x in rows.items():
        if s in local or x.get('sector'):
            continue
        if (s not in out or time.time()-out[s][1]>30*86400) and failures<5:
            time.sleep(.45)
            try:
                v=requests.get('https://push2.eastmoney.com/api/qt/stock/get',
                    params={'secid':('1.' if s.startswith('6') else '0.')+s,'fields':'f57,f58,f127'},timeout=5)
                if v.status_code in (403,429):
                    failures=5
                v.raise_for_status()
                a=v.json()['data']
                if a and a['f57']==s and a['f127'] not in (None,'-',''):
                    out[s]=[a['f127'],time.time()]
                    failures=0
                else:
                    failures+=1
            except (ValueError,TypeError,KeyError,requests.RequestException):
                failures+=1
        if s in out and time.time()-out[s][1]<90*86400:
            x.update(sector=out[s][0],sector_source='Eastmoney f127')
    write(cache,out)
    details=BASE/'CN'/'company-industries.json'
    profiles=read(details)
    failures=0
    for s,x in rows.items():
        if (s in local or x.get('sector')) and (s in sub or x.get('industry')):
            continue
        if (s not in profiles or time.time()-profiles[s][2]>30*86400) and failures<5:
            time.sleep(.45)
            venue={'BSE':'BJ','SZSE':'SZ','SSE':'SH'}[x['venue']]
            try:
                resp=requests.get('https://emweb.securities.eastmoney.com/PC_HSF10/CompanySurvey/PageAjax',
                                  params={'code':venue+s},timeout=5)
                if resp.status_code in (403,429):
                    failures=5
                resp.raise_for_status()
                row=resp.json()['jbzl'][0]
                levels=(row.get('EM2016') or '').split('-')
                if row['SECUCODE']==s+'.'+venue and len(levels)==3 and all(levels):
                    profiles[s]=[levels[1],levels[2],time.time()]
                    failures=0
                else:
                    failures+=1
            except (ValueError,IndexError,TypeError,KeyError,requests.RequestException):
                failures+=1
        if s in profiles and time.time()-profiles[s][2]<90*86400:
            if not x.get('sector') and s not in local:
                x.update(sector=profiles[s][0],sector_source='Eastmoney EM2016')
            if not x.get('industry'):
                x.update(industry=profiles[s][1],industry_source='Eastmoney EM2016')
    write(details,profiles)
