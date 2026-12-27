"""Read-only forward study on frozen signal-day cohorts and observed closes."""
import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from modules.monitor.forward_book import COST_BPS, research
from modules.monitor.slow_trend import TIERS, VERSION


def summary(folder, costs=COST_BPS):
    if not costs or any(not isinstance(c, int) or not 0 <= c < 10000 for c in costs):
        raise ValueError('round-trip costs must be integers from 0 to 9999 bp')
    return dict(version=VERSION, reference_version='slow-4 shadow on the same frozen inputs',
                entry='next_session_close', window='trading_sessions', scope='overlapping_observations',
                basis='unadjusted closes, initially equal weighted, no rebalancing',
                fees_included=False, round_trip_bps=list(costs),
                assumptions='net_scenarios_pct subtracts the indicated round-trip bps from each complete gross return',
                groups='top 10 per profile, reference = previous steady, same_pool = all new eligible, tag = all hits',
                risk='worst MAE from entry and worst drawdown from peak, close-only complete paths, signed percent',
                limitations='no fills, corporate action adjustment or real costs; review missing outcomes and coverage',
                markets={m: research(folder, m, costs) for m in TIERS})


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cost-bps', nargs='+', type=int, default=COST_BPS, help='hypothetical round-trip costs')
    args = parser.parse_args()
    print(json.dumps(summary(ROOT / 'data/slow_trend', args.cost_bps), allow_nan=False, ensure_ascii=False, indent=2))
