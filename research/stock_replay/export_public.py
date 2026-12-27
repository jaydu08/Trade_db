"""Read only dated public quotes and OHLC source fields. Run on the data host."""
import csv
import gzip
import io
import json
from pathlib import Path
import sqlite3
import sys
from contextlib import closing


def export(data, w):
    with closing(sqlite3.connect(f"file:{data / 'ledger.db'}?mode=ro", uri=True)) as db:
        for row in db.execute("""
            SELECT market, date, symbol, name, close, source, updated_at
            FROM trenddailybar WHERE market IN ('CN','HK','US') AND close > 0
            ORDER BY market, date, symbol, source
        """):
            w.writerow(row)
    for sub in ('agent_market_scan', 'agent_us_closes'):
        for path in sorted((data / sub).glob('????-??-??.json')):
            raw = json.loads(path.read_text())
            for market, segment in raw.get('markets', {'US':raw}).items():
                for item in segment.get('items', []):
                    w.writerow((market, segment['session_date'], item['symbol'], item.get('name'),
                                item['price'], 'scan_eod', raw['generated_at']))


if __name__ == '__main__':
    with gzip.GzipFile(fileobj=sys.stdout.buffer, mode='wb', mtime=0) as compressed:
        with io.TextIOWrapper(compressed, encoding='utf8') as sink:
            export(Path(sys.argv[1]), csv.writer(sink))
