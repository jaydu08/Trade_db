"""Separate drill-downs. A business keyword is not an official industry label."""
from collections import defaultdict
from contextlib import closing
import re
import sqlite3

from modules.monitor.slow_trend import canonical
from modules.monitor.sector_rotation import _label

# Require both a dated parent sector and product evidence. Ambiguities are excluded.
RULES = {
    '信息技术': {
        '半导体': '半导体|集成电路|芯片设计|晶圆|semiconductor',
        '网络安全': '网络安全|信息安全|cybersecurity',
        '软件与云服务': '软件|云计算|云服务|SaaS|software',
        '电子硬件': '电子元器件|印刷电路板|电子零部件|光学元件|消费电子|电子设备制造',
    },
    '医疗健康': {
        '医疗器械': '医疗设备|医疗器械|外科器械|medical device',
        '药物研发与制药': '制药|生物医药|药物开发|生物技术|药品研发|临床阶段|治疗药物|biopharma',
        '医疗服务': '医疗服务|医院管理|诊所|健康保险',
    },
    '金融': {
        '银行': '商业银行|银行控股|银行服务|存款业务|银行业务|bank holding',
        '保险': '人寿保险|保险集团|保险公司|财产保险|再保险',
        '证券与资管': '资产管理|证券经纪|证券公司|投资管理|投资银行',
    },
    '可选消费': {
        '汽车产业': '汽车制造|汽车零部件|电动汽车|乘用车|新能源汽车|汽车经销',
        '服饰鞋履': '运动服|运动鞋|服装|服饰|鞋类',
        '酒店旅行': '酒店|旅游|度假村|博彩',
        '零售电商': '电子商务|电商平台|零售商|连锁零售',
    },
    '通信服务': {
        '游戏与内容': '游戏开发|网络游戏|影视|流媒体|电影制作',
        '电信运营': '电信服务|移动通信服务|电信运营|宽带服务',
    },
    '能源': {'石油天然气': '油气|天然气|原油|石油','煤炭': '煤炭|焦煤'},
    '基础材料': {'金属矿业':'矿产|金矿|铜矿|有色金属|黄金开采|矿业','化工材料':'化工|化学品|化学材料'},
    '工业': {'航空航天':'航天|航空发动机|航空航天|国防系统','物流运输':'物流|货运|航运|快递|航空运输',
           '电气设备':'电力设备|输配电|电气设备|电气产品'},
    '公用事业': {'电力':'电力业务|发电|供电|电力公司'},
    '房地产': {'地产开发':'房地产开发|物业开发|地产开发','物业管理':'物业管理服务|物业服务企业'},
    '必选消费': {'食品饮料':'食品|饮料|乳制品|啤酒|白酒'},
}


def detail_labels(root, market, end, sectors, panel):
    if market == 'CN':
        from modules.monitor.forward_book import frozen_session
        try:
            frozen = frozen_session(root/'data/slow_trend',market,end)
            labels = (frozen or {}).get('data',{}).get('classifications',{})
            return {s:(r['subindustry'],'本地细分行业',str(end)) for s,r in labels.items()
                    if s in panel and r.get('subindustry') and _label(sectors.get(s),end)}
        except (OSError,ValueError,KeyError,TypeError):
            return {}
    hints = defaultdict(list)
    try:
        with closing(sqlite3.connect(f"file:{root}/data/meta.db?mode=ro",uri=True,timeout=2)) as db:
            for sym, main, profile, stamp in db.execute("""
                SELECT a.symbol,p.main_business,p.company_profile,date(p.updated_at)
                FROM asset a JOIN asset_profile p ON p.symbol=a.symbol
                WHERE a.market=? AND a.asset_type='STOCK' AND date(p.updated_at)<=?""",
                (market,str(end))):
                s=canonical(sym,market)
                parent=_label(sectors.get(s),end)
                if s not in panel or parent not in RULES:
                    continue
                text=f'{main or ""} {profile or ""}'[:1200]
                matches=[k for k,v in RULES[parent].items() if re.search(v,text,re.I)]
                hints[s].append((matches[0],'主营关键词',stamp) if len(matches)==1 else None)
    except sqlite3.Error:
        return {}
    return {s:rows[0] for s,rows in hints.items() if len(rows)==1 and rows[0]}


def member_names(root, market, panel, names):
    missing={s for s in panel if not names.get(s) or names[s]==s}
    if not missing:
        return names
    candidates=defaultdict(set)
    try:
        with closing(sqlite3.connect(f"file:{root}/data/meta.db?mode=ro",uri=True,timeout=2)) as db:
            for sym,name in db.execute("SELECT symbol,name FROM asset WHERE market=? AND asset_type='STOCK'",(market,)):
                s=canonical(sym,market)
                if s in missing and name and name!=s:
                    candidates[s].add(name)
    except sqlite3.Error:
        return names
    return {**names,**{s:next(iter(v)) for s,v in candidates.items() if len(v)==1}}
