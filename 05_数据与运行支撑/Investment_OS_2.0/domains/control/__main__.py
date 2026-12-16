"""Local control journal CLI. An action reads one object from stdin."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys

from .service import dispatch, overview
from .storage import STATE


def _unique(items):
    result = dict(items)
    if len(items) != len(result):
        raise ValueError("Duplicate fields")
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("action", nargs="?", default="overview")
    parser.add_argument("--state-dir", type=Path, default=STATE)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.action == "overview":
            if args.write:
                raise ValueError("Overview is read-only")
            result = overview(args.state_dir)
        else:
            data = json.load(sys.stdin, object_pairs_hook=_unique)
            result = dispatch(args.action, data, state=args.state_dir, write=args.write)
        print(json.dumps(result, ensure_ascii=False, allow_nan=False, sort_keys=True))
    except (ValueError, OSError, RuntimeError, sqlite3.Error, RecursionError) as error:
        parser.exit(2, f"Control action rejected: {error}\n")


if __name__ == "__main__":
    main()
