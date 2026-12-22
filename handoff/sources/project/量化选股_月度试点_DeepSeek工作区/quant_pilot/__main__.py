"""Local entry point. Running without subcommands only prints the plan."""

import argparse
import json
from pathlib import Path
import sys

from .io_contract import read_inputs
from .pipeline import evaluate, month_schedule, parse_config, run_rank, snapshot

WORKSPACE = Path(__file__).resolve().parent.parent


def main(argv=None):
    parser = argparse.ArgumentParser(description="Nasdaq monthly factor pilot")
    parser.add_argument("--config", type=Path, default=WORKSPACE / "config.json")
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("plan", help="print scope without reading inputs")
    preflight = sub.add_parser("preflight", help="validate local data without calculating factor values")
    preflight.add_argument("--input", required=True, type=Path)
    for command in ("run-raw", "run", "evaluate"):
        verb = sub.add_parser(command)
        verb.add_argument("--input", required=True, type=Path)
        verb.add_argument("--output", required=True, type=Path)
        verb.add_argument("--run-id", required=True)
        verb.add_argument("--confirm-compute", action="store_true", required=True)
        if command == "evaluate":
            verb.add_argument("--ranking", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "evaluate":
            result = evaluate(args.input, args.ranking, args.output, args.run_id)
            print(result)
            return 0
        config = parse_config(args.config)
        if args.command in ("run", "run-raw"):
            print(run_rank(args.input, args.output, args.run_id, config, raw_only=args.command == "run-raw"))
        elif args.command == "preflight":
            root, manifest, _ = snapshot(args.input)
            calendar, universe, market, financial = read_inputs(root, manifest)
            _, schedule = month_schedule(calendar, config)
            absent = [d.isoformat() for d, _, _ in schedule if d not in universe]
            print(json.dumps({"status": "CENSUS_MISSING" if absent else "SCHEMA_OK",
                              "snapshot_id": manifest["snapshot_id"], "sessions": len(calendar),
                              "planned_months": len(schedule), "missing_census": absent,
                              "market_ids": len(market), "fiscal_ids": len(financial),
                              "factor_values_computed": 0, "source_truth_verified": False}))
            return 3 if absent else 0
        else:
            print(json.dumps({"mode": "PLAN_ONLY", "formal_compute": "PAUSED", **config},
                             ensure_ascii=False, indent=2))
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
