"""Read or replay a source-registered historical merger through native 03 SQLite."""
import argparse
import json
from pathlib import Path
import sys

from historical_merger_registry import registered_packet
from historical_portfolio import hash_body, load_book, persist


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("replay", "read"))
    parser.add_argument("--packet", type=Path, required=True)
    parser.add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    try:
        packet = json.loads(args.packet.read_bytes())
        registered_packet(packet)
        book = persist(args.db, packet) if args.mode == "replay" else load_book(args.db, hash_body(packet))
    except (ValueError, KeyError, TypeError) as error:
        print(str(error), file=sys.stderr)
        return 2
    print(json.dumps(book, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
