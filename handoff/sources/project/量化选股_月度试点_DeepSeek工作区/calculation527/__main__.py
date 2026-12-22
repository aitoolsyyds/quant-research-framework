"""Read-only plan and synthetic verification. Does not start formal jobs."""

import argparse
import json
import sys

from .catalog import WORKSPACE, registry, summary, write_table
from .selfcheck import selfcheck


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="operation")
    sub.add_parser("plan", help="reconcile source ID, current definition, component code and version")
    sub.add_parser("export-route-table", help="write an updated 527-row route table to this workspace")
    check = sub.add_parser("self-check", help="exercise the formulas with generated data only")
    check.add_argument("--families", nargs="+", help="optional list of exact family IDs")
    args = parser.parse_args()
    try:
        if args.operation == "self-check":
            success = True
            for family, result in selfcheck(args.families):
                print(json.dumps({"family": family, **result}, ensure_ascii=False, sort_keys=True), flush=True)
                success &= not result["component_errors"] and not result["states"].get("REJECTED")
            return 0 if success else 3
        records = dict(registry())
        if args.operation == "export-route-table":
            write_table(WORKSPACE / "contracts" / "527逐项计算入口.csv", records)
        print(json.dumps(summary(records), ensure_ascii=False, indent=2))
    except (OSError, ValueError, TypeError, KeyError, ImportError) as error:
        print(f"ERROR: {type(error).__name__}: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
