"""Read 03's isolated SPY round trip and calculate its report with original 04."""
import argparse
from datetime import datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
import sys

LANE = Path("05_数据与运行支撑/项目地图/V1.2并行分派")
OPTION_REPLAY = LANE / "research/wave4"
PERFORMANCE = LANE / "portal"


def project(root, database):
    sys.path[:0] = [str(root / OPTION_REPLAY), str(root / PERFORMANCE)]
    from option_replay import snapshot
    from performance import BASIS, SCHEMA, build_report, document, money, require, timestamp

    book = snapshot(database, "spy")
    model = book.get("same_day_close")
    require(model is not None and model["formal_admission"] is False and model["actual_fills"] is False
            and [event["kind"] for event in book["events"]] == ["initial_cash", "open", "mark", "close"],
            "SPY_ROUND_TRIP_REPORT_REQUIRES_MODELED_CLOSE")
    initial, opened, marked, closed = book["events"]
    first = book["terms"]["quote"]["observed_at_utc"]
    baseline = timestamp((datetime.fromisoformat(first) - timedelta(seconds=1)).isoformat())
    cutoff = model["model_valuation_cutoff_utc"]
    available = closed["detail"]["local_recorded_at_utc"]

    def point(event, at, positions):
        return {"as_of": at, "available_at": available, "event_upper_seq": event["event_seq"],
                "cash": money(Decimal(event["available_cash_cents"]).scaleb(-2)), "positions": positions,
                "fees_to_date": "0.00"}

    mark = {"instrument_id": book["terms"]["instrument_id"], "quantity": "1",
            "mark": {"ref": marked["ledger_id"], "price": money(Decimal(marked["option_mark_cents"]).scaleb(-2)),
                     "as_of": first, "available_at": available}}
    require(opened["detail"]["modeled_entry_at_utc"] == marked["detail"]["marked_from_quote_at_utc"] == first
            and closed["detail"]["modeled_exit_cut_at_utc"] == cutoff
            and book["contracts_open"] == book["unresolved_expiries"] == 0 and book["settlement_receivable_usd"] == "0.00",
            "SPY_ROUND_TRIP_SOURCE_MISMATCH")
    ledger = {"schema": SCHEMA, "publisher": "03", "scope": "isolated_spy_option_same_day_model",
              "account_id": "wave23-spy-research-control", "currency": "USD", "return_basis": BASIS,
              "valuation_basis": "model_funding_then_1545_mid_and_eod_bid_exit",
              "cash_flow_policy": "no_external_cash_flows", "cost_policy": "zero_assumed_commission",
              "execution_assumptions": {
                  "actual_fills": False, "formal_admission": False,
                  "historical_project_received_at_utc": None, "eod_observation_at_utc": None,
                  "actual_cleared_cash_delivery_at_utc": None,
                  "eod_model_cut_at_utc": cutoff, "local_recorded_at_utc": available,
                  "modeled_funding_valuation_precedes_reference_quote": True,
                  "modeled_exit_proceeds_posted_to_local_cash_on_close": True,
              },
              "source_ledger_id": closed["ledger_id"], "source_ledger_sha256": document(book)[1],
              "valuations": [point(initial, baseline, []), point(marked, first, [mark]), point(closed, cutoff, [])]}
    report = build_report(ledger)
    require(report["closing_nav"] == book["cash_usd"] == book["nav_usd"] and report["fees"] == "0.00",
            "SPY_ROUND_TRIP_04_CASH_OR_FEE_MISMATCH")
    return {"input": ledger, "report": report}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--db", type=Path, required=True)
    cli.add_argument("--source-tree", type=Path, help="Project root. Defaults to the source tree enclosing this script.")
    args = cli.parse_args()
    candidates = (args.source_tree.resolve(),) if args.source_tree is not None else Path(__file__).resolve().parents
    root = next((path for path in candidates if (path / OPTION_REPLAY / "option_replay.py").is_file()
                 and (path / PERFORMANCE / "performance.py").is_file()), None)
    if root is None:
        cli.error("Project source tree with option_replay.py and performance.py not found. Pass --source-tree PROJECT.")
    print(json.dumps(project(root, args.db.resolve()), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
