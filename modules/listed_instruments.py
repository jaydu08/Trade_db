"""Conservative non-common listing identities for Trade_db's stock screens.

None means unresolved, not a positive common-share classification. The two
existing ETF buckets include ETPs for ranking, not a legal form determination.
Rules are scoped to the listing market and the current catalogue, not ticker
history. No symbol matching by issuer, underlying, prefix fragment or suffix.
"""
import re

from modules.market_sessions import us_ticker
from modules.monitor.global_etf_universe import ASSET_META

# Short source identifiers keep the same evidence affordable in every snapshot.
SOURCES = {
    'AdvisorShares MSOS': 'https://advisorshares.com/etfs/MSOS/',
    'Grayscale GBTC': 'https://etfs.grayscale.com/gbtc',
    'Fidelity FETH (ETP)': 'https://www.fidelity.com/etfs/find-an-etf',
    'Direxion GUSH/DRIP': 'https://www.direxion.com/product/daily-sp-oil-gas-exp-prod-bull-bear-2x-etfs',
    'Amplify SILJ': 'https://amplifyetfs.com/SILJ/',
    'SEC DXYZ 000121390026095201': 'https://www.sec.gov/Archives/edgar/data/1843974/000121390026095201/ea0302101-01_ncsrs.htm',
    'SEC VCX 000162828026070869': 'https://www.sec.gov/Archives/edgar/data/1640967/000162828026070869/rc-20260930.htm',
    'SEC MSTR 000119312526435451': 'https://www.sec.gov/Archives/edgar/data/1050446/000119312526435451/mstr-20261028.htm',
    'SEC SMCIP 000119312526270430': 'https://www.sec.gov/Archives/edgar/data/1375365/000119312526270430/d151436d8k.htm',
    'SEC NFEGP 000174972326000172': 'https://www.sec.gov/Archives/edgar/data/1749723/000174972326000172/nfe-20261029.htm',
    'HKEX SCAP 2026-03-12': 'https://www.hkex.com.hk/-/media/HKEX-Market/Products/Securities/Stock-Code-Allocation-Plan/scap.pdf',
    'HKEX IFP BQJ610': 'https://ifp.hkex.com.hk/fund-repository/zh-HK/fund/BQJ610',
    'HKEX IFP BWT200': 'https://ifp.hkex.com.hk/fund-repository/zh-HK/fund/BWT200',
    'HKEX IFP BVZ635': 'https://ifp.hkex.com.hk/fund-repository/zh-HK/fund/BVZ635',
    'HKEX 07552': 'https://www.hkexnews.hk/listedco/listconews/sehk/2025/0829/2025082901858_c.pdf',
    'HKEX 07500': 'https://www1.hkexnews.hk/listedco/listconews/sehk/2025/0430/2025043000857.pdf',
}

_US = {
    'MSOS': ('ETF', 'AdvisorShares MSOS'),
    'GBTC': ('ETF', 'Grayscale GBTC'),
    'FETH': ('ETF', 'Fidelity FETH (ETP)'),
    'SILJ': ('ETF', 'Amplify SILJ'),
    'GUSH': ('LEVERAGED_ETF', 'Direxion GUSH/DRIP'),
    'DRIP': ('LEVERAGED_ETF', 'Direxion GUSH/DRIP'),
    'DXYZ': ('CLOSED_END_FUND', 'SEC DXYZ 000121390026095201'),
    'VCX': ('CLOSED_END_FUND', 'SEC VCX 000162828026070869'),
    'NFEGP': ('PREFERRED', 'SEC NFEGP 000174972326000172'),
    # Depositary interests in mandatory convertible preferred stock, not SMCI.
    'SMCIP': ('PREFERRED', 'SEC SMCIP 000119312526270430'),
    **dict.fromkeys(('STRC', 'STRD', 'STRF', 'STRK'), ('PREFERRED', 'SEC MSTR 000119312526435451')),
}
# Retain existing explicit Trend and heatmap identities even with truncated names.
_US_LEVERAGED = frozenset("""
    TQQQ SQQQ SOXL SOXS SPXL SPXS TNA TZA UVXY SVXY LABU LABD BOIL KOLD DUST NUGT
    JNUG JDST FAS FAZ TECL TECS WEBL WEBS YINN YANG NVD NVDL NVDS NVDU TSLL TSLS
    TSLQ TSDD TSLZ TSLT MSTX MSTZ MSTU MUU MULL AMDL AMDS BABX AAPU AAPD GGLL
    GGLS CONL ZSL AGQ UCO SCO NOWL AVGU AVL AVS
""".split())
_US_ETP = frozenset('DIA VOO GLD SLV SOXX VTI ARKK VXX IBIT TLT XLE IVV'.split())

_HK_LI = {
    '07226': 'HKEX IFP BQJ610', '07500': 'HKEX 07500', '07552': 'HKEX 07552',
    '07709': 'HKEX IFP BWT200', '07747': 'HKEX IFP BVZ635',
    '09747': 'HKEX IFP BVZ635',  # Historical USD counter. Not proof of active trading.
}
# Exchange allocation ranges apply to actual listings only. In particular
# 074xx and 076xx are main board ranges, not leveraged product identifiers.
_HK_RANGES = {
    'LEVERAGED_ETF': ((7200,7399), (7500,7599), (7700,7799),
                      (9200,9399), (9500,9599), (9700,9799),
                      (87200,87399), (87500,87599), (87700,87799)),
    'ETF': ((2800,2849), (3000,3199), (3400,3599),
            (9000,9199), (9400,9499), (9800,9849), (41500,41599),
            (82800,82849), (83000,83199), (83400,83599)),
    'PREFERRED': ((4600,4699), (84600,84699)),
}

# A product word is required. "Preferred Bank", "Bear", "Trust", "Fund",
# "Depositary Shares" or the last letter P by themselves say nothing definitive.
_ETF = re.compile(r'(?<![a-z0-9])ETF(?![a-z0-9])|\bexchange[- ]traded fund\b|交易型开放式|交易型開放式', re.I)
_LEVERAGED = re.compile(r'(?<!\d)(?:[23](?:\.0)?|1\.5)\s*(?:x\b|倍)|\b(?:leveraged|inverse)\b|'
                        r'两倍|兩倍|二倍|三倍|反向|做空|杠杆|槓桿', re.I)
_CLOSED = re.compile(r'\bclosed[- ]end (?:fund|management investment company)\b|封闭式基金|封閉式基金', re.I)
_PREF = re.compile(r'\b(?:preferred|preference) (?:stock|shares?)\b|优先股|優先股', re.I)


def resolve(market, symbol, name=''):
    """Return {asset_type, source} for positive identifications only."""
    market = str(market or '').strip().upper()
    raw = str(symbol or '').strip().upper()
    if market == 'US':
        code = us_ticker(raw)
        if not re.fullmatch(r'[A-Z][A-Z0-9]*(?:[.-][A-Z0-9]+)*', code):
            return None
        if code in _US:
            kind, source = _US[code]
            return dict(asset_type=kind, source=source)
        if code in ('FNGU', 'FNGD'):
            return dict(asset_type='LEVERAGED_ETF', source='Trade_db leveraged ETN catalogue')
        if code in _US_LEVERAGED:
            return dict(asset_type='LEVERAGED_ETF', source='Trade_db leveraged ETP catalogue')
        if code in _US_ETP:
            return dict(asset_type='ETF', source='Trade_db ETP catalogue')
    elif market == 'HK':
        match = re.fullmatch(r'(?:(?:HK\.?|116\.)([0-9]{1,5})|([0-9]{1,5})(?:\.HK)?)', raw)
        if not match:
            return None
        code = (match[1] or match[2]).zfill(5)
        if code in _HK_LI:
            return dict(asset_type='LEVERAGED_ETF', source=_HK_LI[code])
        counter = int(code)
        for kind, ranges in _HK_RANGES.items():
            if any(lo <= counter <= hi for lo, hi in ranges):
                return dict(asset_type=kind, source='HKEX SCAP 2026-03-12')
    elif market == 'CN' and re.fullmatch(r'[0-9]{6}', raw):
        code = raw
    else:
        return None

    if (code if market == 'US' else f'{market}.{code}') in ASSET_META:
        return dict(asset_type='ETF', source='Trade_db global_etf_universe')
    label = ' '.join(str(name or '').split())
    if _ETF.search(label):
        kind = 'LEVERAGED_ETF' if _LEVERAGED.search(label) else 'ETF'
    elif _CLOSED.search(label):
        kind = 'CLOSED_END_FUND'
    elif _PREF.search(label) and not re.search(r'\bfund\b|基金', label, re.I):
        kind = 'PREFERRED'
    else:
        return None
    return dict(asset_type=kind, source='explicit instrument name')
