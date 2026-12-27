"""Summarize forward observations without re-running historical selection."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from modules.monitor.forward_book import evaluate
from modules.monitor.slow_trend import TIERS, VERSION


def summary(folder):
    return dict(version=VERSION, entry='next_session_close', window='trading_sessions',
                scope='overlapping_observations', fees_included=False,
                markets={m: [evaluate(folder, m, h) for h in (5, 20)] for m in TIERS})


if __name__ == '__main__':
    print(json.dumps(summary(ROOT / 'data/slow_trend'), allow_nan=False, indent=2))
