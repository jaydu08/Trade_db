"""Build sidecars for the latest valid archived picks or an explicit archive date."""
import argparse
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from modules.analysis.tg_daily_board import BOARD_DIR, read_board
from modules.monitor.daily_catalyst import MARKETS, refresh, window


def latest(market):
    for path in sorted(Path(BOARD_DIR).glob(f'{market}_*.json'), reverse=True):
        day = path.stem.split('_', 1)[1]
        try:
            window(market, day)
            return day
        except ValueError:
            continue


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--market', choices=MARKETS)
    parser.add_argument('--date', help='Archive date YYYY-MM-DD (US is the next Beijing date)')
    parser.add_argument('--search', action='store_true', help='Enable bounded DeepSeek Search + Flash for missing events')
    args = parser.parse_args()
    provider = None
    if args.search:
        try:
            from modules.monitor.catalyst_provider import client
            from modules.monitor.daily_catalyst import DIRECTORY
            provider = client(DIRECTORY)
        except Exception as exc:
            print('Search unavailable, retaining free sources:',type(exc).__name__)
    try:
        run(args,provider)
    finally:
        if provider:
            print('DeepSeek daily events',dict(provider.stats))
            provider.close()


def run(args, provider):
    for market in [args.market] if args.market else MARKETS:
        day = args.date or latest(market)
        board = read_board(market, day) if day else None
        if not board or board.get('date') != day or board.get('market') != market:
            print(market, day, 'missing archive')
            continue
        try:
            window(market, day)
        except ValueError:
            print(market, day, 'closed or unknown session')
            continue
        data = refresh(board,provider=provider)
        print(market, day, len(data['events']), '/', len(board['items']), data.get('supplement',{}))


if __name__ == '__main__':
    main()
