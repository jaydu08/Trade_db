"""Business clues from dated public profiles. Never substitute hints for a peer classification."""
import logging
import sqlite3
from contextlib import closing
from collections import defaultdict
import re

from modules.monitor.slow_trend import canonical, equity

# Explicit company disclosures can override obsolete business descriptions.
TREASURY={
    'MSTR':('BTC','2026-03-01','https://www.sec.gov/Archives/edgar/data/1050446/000105044626000020/mstr-20251231.htm'),
    'BNC':('BNB','2025-08-06','https://www.sec.gov/Archives/edgar/data/1482541/000164117225022633/ex99-1.htm')
}
PATTERNS={
    '晶圆代工':r'晶圆代工|晶圆制造服务',
    '半导体设备':r'半导体设备|光刻机|半导体制造设备',
    '芯片设计':r'芯片设计|集成电路设计|半导体器件设计|图形处理器',
    '存储芯片':r'存储芯片|闪存芯片|DRAM|NAND闪存',
    '光通信':r'光模块|光收发器|光通信设备',
    '算力基础设施':r'算力基础设施|AI Hyperscaler|加速计算|GPU云',
    '机器人':r'工业机器人|人形机器人|机器人制造',
    '电动汽车':r'电动汽车|新能源汽车',
    '生物制药':r'生物制药|生物药物',
    '创新药研发':r'创新药物|创新药研发|靶向疗法',
    '针织制造':r'针织制造商|针织服装制造',
    '数字广告':r'广告解决方案|数字广告平台',
    '社交平台':r'社交平台|社交网络服务|通信和社交服务',
    '网络安全':r'网络安全平台|网络安全解决方案',
    '游戏开发':r'网络游戏开发|游戏开发商',
    '互联网零售':r'电子商务平台|在线零售商|电商平台',
    '动力电池':r'动力电池|电动汽车电池',
    '电力设备':r'输配电设备|电力设备制造',
    '轨道交通':r'轨道交通装备|轨道交通电气',
    '商业航天':r'卫星制造|商业航天|运载火箭',
}
PATTERNS={k:re.compile(v,re.I) for k,v in PATTERNS.items()}


def enrich_clues(folder,data,end):
    """Retain dates and sparse, auditable labels only. Raw profile text stays local."""
    mapping=data.setdefault('classifications',{})
    m=data['market']
    if m=='US':
        for sym,(asset,since,source) in TREASURY.items():
            if str(end)>=since:
                mapping[sym]=dict(themes=['加密财库',asset+'财库'],reference_asset=asset,
                                  theme_sources={'加密财库':source,asset+'财库':source},kind='issuer_disclosure')
    path=folder.parent/'meta.db'
    if m=='CN' or not path.is_file():
        return
    profiles=defaultdict(list)
    try:
        with closing(sqlite3.connect(f'file:{path}?mode=ro',uri=True,timeout=2)) as db:
            for symbol,name,main,profile,stamp in db.execute("""
                SELECT a.symbol,a.name,p.main_business,p.company_profile,date(p.updated_at)
                FROM asset a JOIN asset_profile p ON a.symbol=p.symbol
                WHERE a.market=? AND a.asset_type='STOCK' AND date(p.updated_at)<=?""",(m,str(end))):
                key=canonical(symbol,m)
                if equity(key,name,m) and not (m=='US' and key in TREASURY):
                    profiles[key].append((f'{main or ""} {profile or ""}'[:1400],stamp))
    except sqlite3.Error as exc:
        logging.getLogger(__name__).warning('Profile tags unavailable: %s',type(exc).__name__)
        return
    for sym,items in profiles.items():
        if len(items)!=1:
            continue
        text,stamp=items[0]
        tags=[k for k,p in PATTERNS.items() if p.search(text)][:3]
        if tags:
            item=mapping.setdefault(sym,dict(themes=[]))
            item['profile_hints']=tags
            item['profile_updated']=stamp
