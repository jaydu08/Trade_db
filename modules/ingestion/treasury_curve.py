"""US Treasury daily par yields. Separate real and nominal feeds. No price returns."""
from datetime import date, datetime, timedelta, timezone
import hashlib
import math
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo

import requests

from modules.ingestion.official_rates import expected_observation

URL = 'https://home.treasury.gov/resource-center/data-chart-center/interest-rates/pages/xml'
CURVES = {
    'daily_treasury_yield_curve': {'BC_2YEAR': ('DGS2', '美债 2Y'), 'BC_10YEAR': ('DGS10', '美债 10Y')},
    'daily_treasury_real_yield_curve': {'TC_10YEAR': ('DFII10', '美债 10Y 实际利率')},
}


def windows(observations, end):
    """Yield changes in bp. Look back calendar days to previous scheduled publication."""
    out = {}
    for days in (7, 30):
        target = end - timedelta(days=days)
        baseline = expected_observation(datetime(target.year, target.month, target.day, 18,
                                                 tzinfo=ZoneInfo('America/New_York')))
        if baseline in observations and end in observations:
            out[str(days)] = dict(baseline_date=str(baseline), end_date=str(end),
                                  baseline_value=observations[baseline],
                                  change_bp=round(100 * (observations[end]-observations[baseline]), 2))
    return out


def parse_curve(raw, kind, month):
    if len(raw) > 512_000 or b'<!DOCTYPE' in raw.upper():
        raise ValueError('invalid Treasury XML')
    values = {k: {} for k in CURVES[kind]}
    for record in ET.fromstring(raw).iterfind('.//{*}properties'):
        row = {e.tag.split('}')[-1]: e.text for e in record}
        day = date.fromisoformat(row['NEW_DATE'][:10])
        if day.strftime('%Y%m') != month or day.weekday() > 4:
            raise ValueError('wrong Treasury observation date')
        for field, points in values.items():
            if not row.get(field):
                continue
            value = float(row[field])
            if day in points or not math.isfinite(value) or not -20 < value < 100:
                raise ValueError('duplicate or invalid Treasury observation')
            points[day] = value
    if not all(values.values()):
        raise ValueError('wrong curve or missing observations')
    return values


def fetch_treasury(now, reference, getter=requests.get):
    expected = expected_observation(now)
    end_month = expected.strftime('%Y%m')
    months = sorted({(expected - timedelta(days=n)).strftime('%Y%m') for n in range(38)}, reverse=True)
    refs = {row['id']: row for row in reference}
    rows = []
    for kind, fields in CURVES.items():
        history = {k: {} for k in fields}
        for month in months:
            try:
                with getter(URL, params={'data': kind, 'field_tdr_date_value_month': month},
                            timeout=(3, 7), stream=True) as response:
                    response.raise_for_status()
                    raw = bytearray()
                    for block in response.iter_content(32768):
                        raw.extend(block)
                        if len(raw) > 512_000:
                            raise ValueError('oversized Treasury XML')
                    curve = parse_curve(bytes(raw), kind, month)
                    if month == end_month:
                        source_url, digest = response.url, hashlib.sha256(raw).hexdigest()
                    for field in fields:
                        history[field].update(curve[field])
            except (requests.RequestException, ValueError, KeyError, TypeError, ET.ParseError):
                if month == end_month:
                    raise
                # A missing baseline may not invalidate an independently verified close.
                break
        for field, (sid, name) in fields.items():
            points = history[field]
            if expected not in points:
                raise ValueError('Treasury current observation missing')
            ref = refs.get(sid)
            if ref and ref.get('asof') and ref.get('value') is not None:
                old = date.fromisoformat(ref['asof'][:10])
                if old in points and (ref.get('unit') != '%' or
                        not math.isclose(float(ref['value']), points[old], abs_tol=.005)):
                    raise ValueError('Treasury overlap or unit mismatch: '+sid)
            prior = expected_observation(datetime(expected.year, expected.month, expected.day, 8,
                                                 tzinfo=ZoneInfo('America/New_York')))
            value = points[expected]
            rows.append(dict(id=sid, name=name, unit='%', group='利率', value=value, asof=str(expected),
                             change=round(value-points[prior], 4) if prior in points else None,
                             change_unit='percentage_points', yield_windows=windows(points,expected),
                             official_series=field, source='U.S. Treasury · '+kind, url=source_url,
                             source_checked_at=datetime.now(timezone.utc).isoformat(), raw_sha256=digest,
                             fallback_reason='FRED daily yields absent or lag expected release'))
    return rows
