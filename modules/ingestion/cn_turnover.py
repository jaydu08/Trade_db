"""Optional BaoStock >= 0.9.4. Public unadjusted A-share closes and turnover in CNY.

One anonymous SDK session per batch, one all-stock request per distinct date.
The SDK has process-global socket state and can block even during logout. Keep
that state in a bounded child process and retain completed days on timeouts.
"""
from contextlib import redirect_stdout
from datetime import date
import json
import logging
import math
import os
from pathlib import Path
import re
import subprocess
import sys

LOG = logging.getLogger(__name__)
_FIELDS = {'code','date','close','low','high','volume','amount','adjustflag','tradestatus'}
_EQUITY = re.compile(r'(?:sh\.(?:60[0-9]{4}|68[89][0-9]{3})|sz\.(?:00|30)[0-9]{4}|bj\.(?:[48][0-9]{5}|92[0-9]{4}))')


def _parse(day, fields, rows):
    """BaoStock stockKData.md: amount in yuan, volume in shares, flag 3 unadjusted."""
    if not _FIELDS.issubset(fields) or len(set(fields)) != len(fields):
        return {}
    out, conflicts = {}, set()
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) != len(fields):
            continue
        item = dict(zip(fields, row))
        code = str(item['code']).lower()
        if (item['date'] != str(day) or not _EQUITY.fullmatch(code)
                or str(item['tradestatus']) != '1' or str(item['adjustflag']) != '3'):
            continue
        try:
            close, low, high, shares, amount = (float(item[k]) for k in
                                                ('close','low','high','volume','amount'))
        except (TypeError, ValueError, OverflowError):
            continue
        if not all(math.isfinite(x) and x > 0 for x in (close, low, high, shares, amount)):
            continue
        # Reject unit mismatches. Never reconstruct amount from price * volume.
        if not (low <= close <= high and low - .01 <= amount / shares <= high + .01):
            continue
        symbol = code[3:]
        quote = (close, amount)
        if symbol in out and out[symbol] != quote:
            conflicts.add(symbol)
        out[symbol] = quote
    for symbol in conflicts:
        del out[symbol]
    return out


def _query(bs, days, output):
    if str(bs.login().error_code) != '0':
        LOG.warning('BaoStock anonymous login failed')
        return
    try:
        for day in days:
            result = bs.query_daily_history_k_AStock(date=str(day))
            if str(result.error_code) != '0':
                LOG.warning('BaoStock all-stock query failed on %s (%s)', day, result.error_code)
                break
            # query_daily_history_k_AStock returns a single unpaginated result.
            rows = _parse(day, result.fields, result.data)
            if rows:
                print(json.dumps([str(day), rows], separators=(',', ':'), allow_nan=False),
                      file=output, flush=True)
            else:
                LOG.warning('No verified BaoStock equity turnover on %s', day)
    finally:
        bs.logout()


def _worker(days):
    output = sys.stdout
    with open(os.devnull, 'w') as quiet, redirect_stdout(quiet):
        try:
            import baostock as bs
            if not callable(getattr(bs, 'query_daily_history_k_AStock', None)):
                LOG.warning('BaoStock daily market API unavailable, need baostock >= 0.9.4')
                return
            _query(bs, days, output)
        except ImportError:
            LOG.warning('Optional BaoStock dependency unavailable')
        except Exception as exc:
            LOG.warning('BaoStock daily market read failed (%s)', type(exc).__name__)


def fetch_many(days: list[date], *, timeout: float = 45) -> dict[date, dict[str, tuple[float, float]]]:
    """Omit unavailable days and symbols, allowing existing sources to fill gaps."""
    requested = {str(d):d for d in days if type(d) is date}
    if not requested:
        return {}
    try:
        run = subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()), *requested],
                             stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, timeout=timeout,
                             env={**os.environ, 'OPENBLAS_NUM_THREADS':'1', 'OMP_NUM_THREADS':'1'})
        raw = run.stdout
        if run.returncode:
            LOG.warning('BaoStock worker exited with code %s', run.returncode)
    except subprocess.TimeoutExpired as exc:
        LOG.warning('BaoStock batch timed out after %s seconds', timeout)
        raw = exc.stdout or b''
    except OSError as exc:
        LOG.warning('Cannot start BaoStock worker (%s)', type(exc).__name__)
        return {}
    result = {}
    # Only newline-terminated records are complete after a killed process.
    for line in raw.split(b'\n')[:-1]:
        try:
            day, rows = json.loads(line)
            if day in requested and rows:
                result[requested[day]] = {s:(close, amount) for s,(close, amount) in rows.items()}
        except (ValueError, TypeError, AttributeError):
            LOG.warning('Ignoring invalid BaoStock worker record')
    return result


def fetch(day: date, *, timeout: float = 45) -> dict[str, tuple[float, float]]:
    return fetch_many([day], timeout=timeout).get(day, {})


if __name__ == '__main__':
    _worker([date.fromisoformat(d) for d in sys.argv[1:]])
