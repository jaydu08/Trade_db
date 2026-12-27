"""HKEX Main Board Daily Quotations, HKD counters only, original EOD turnover.

Official directory: https://www.hkex.com.hk/eng/stat/smstat/dayquot/qtn.asp
The directory lists this and the preceding month. No older availability assumed.
Rows include non-equity products, so the caller still joins by security identity.
"""
from datetime import date
from html import unescape
import logging
import re

import requests

SOURCE = 'HKEX Daily Quotations (Main Board, HKD)'
URL = 'https://www.hkex.com.hk/eng/stat/smstat/dayquot/d{:%y%m%d}e.htm'
LOG = logging.getLogger(__name__)
_MONTHS = 'JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC'.split()
_LIMIT = 5 * 1024 * 1024
_START = re.compile(r'<a\s+name\s*=\s*["\']quotations["\']\s*>\s*QUOTATIONS\s*</a>', re.I)
_STOP = re.compile(br'<a\s+name\s*=\s*["\']sales_all["\']\s*>', re.I)
_INT = r'(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)'
# Two physical rows per security. Never interpret the first row's previous
# close or shares traded as today's closing price or currency turnover.
_FIRST = re.compile(rf'[ *#]*([0-9]{{1,5}}) +.+? +HKD +\S+ +\S+ +\S+ +({_INT}) *')
_SECOND = re.compile(rf' {{15,}}({_INT}(?:\.[0-9]+)?) +\S+ +\S+ +({_INT}) *')


def parse(raw: bytes, day: date) -> dict[str, tuple[float, int]]:
    stop = _STOP.search(raw)
    if not stop:
        return {}
    text = raw[:stop.start()].decode('latin-1')
    start = _START.search(text)
    if not start:
        return {}
    header = text[:start.start()]
    stamp = re.search(r'\bDATE:\s+(\d{1,2})\s+([A-Z]{3})\s+(\d{4})\b', header)
    if (not stamp or 'MAIN BOARD AND TRADING ONLY STOCKS' not in header
            or (int(stamp[1]), stamp[2], int(stamp[3])) != (day.day, _MONTHS[day.month-1], day.year)):
        return {}
    # Page boundaries can occur inside a two-line quote.
    body = unescape(re.sub(r'<[^>]+>', '', text[start.end():]))
    labels = ' '.join(body[:400].split())
    if 'CODE NAME OF STOCK CUR PRV.CLO./ ASK/ HIGH/ SHARES TRADED/ CLOSING BID LOW TURNOVER ($)' not in labels:
        return {}
    rows = {}
    conflicts = set()
    prior = None
    for line in body.splitlines():
        if prior:
            detail = _SECOND.fullmatch(line)
            if detail:
                close = float(detail[1].replace(',', ''))
                amount = int(detail[2].replace(',', ''))
                if close > 0 and amount > 0:
                    if prior in rows and rows[prior] != (close, amount):
                        conflicts.add(prior)
                    rows[prior] = (close, amount)
            prior = None
        if ' HKD ' in line:
            first = _FIRST.fullmatch(line)
            if first and int(first[2].replace(',', '')) > 0:
                prior = first[1].zfill(5)
    for symbol in conflicts:
        rows.pop(symbol, None)
    return rows


def fetch(day: date) -> dict[str, tuple[float, int]]:
    """Return {five_digit_code: (unadjusted_close, HKD)} or {} when unavailable."""
    if day.weekday() >= 5:
        return {}
    try:
        # The subsequent sales records dwarf the quotations section. Stop
        # streaming at the first section boundary and reject truncated reports.
        with requests.get(URL.format(day), timeout=(4, 12), stream=True) as response:
            response.raise_for_status()
            raw = bytearray()
            for chunk in response.iter_content(65536):
                start = max(0, len(raw)-128)
                raw.extend(chunk)
                if len(raw) > _LIMIT:
                    break
                if _STOP.search(raw, start):
                    return parse(bytes(raw), day)
    except requests.RequestException as exc:
        LOG.warning('HKEX quotations unavailable for %s (%s)', day, type(exc).__name__)
    return {}
