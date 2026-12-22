"""Send a sealed 03 book through the actual 03 export and 04 report entry points."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

WORK = Path(__file__).resolve().parents[1] / "V1.2并行分派"
sys.path.insert(0, str(WORK / "portal"))
from performance import amount, build_report, document, instant, require


def build(history_file, benchmarks):
    source = json.loads(history_file.read_bytes())
    confirmed = source["periods"]
    require(bool(confirmed) and confirmed[-1] == source["latest"]
            and confirmed[-1]["event_upper_seq"] == source["confirmed_through_seq"],
            "HISTORY_UNSETTLED_OR_INCOMPLETE")
    exported = subprocess.run(
        [sys.executable, "-B", str(WORK / "execution/for_04.py"), "export", "--ledger", str(history_file)],
        check=True, text=True, capture_output=True,
    )
    ledger = json.loads(exported.stdout)
    require(ledger["source_ledger_id"] == confirmed[-1]["ledger_id"]
            and ledger["source_ledger_sha256"] == document(source)[1], "SOURCE_LEDGER_HASH_MISMATCH")
    valuations = ledger["valuations"]
    require(len(valuations) == len(confirmed) + 1 and valuations[0]["event_upper_seq"] == 0
            and valuations[0]["cash"] == source["initial"]["cash"], "VALUATION_AXIS_MISMATCH")
    for row, event in zip(valuations[1:], confirmed, strict=True):
        require(row["event_upper_seq"] == event["event_upper_seq"] and row["as_of"] == event["as_of"]
                and row["cash"] == event["cash"] and row["fees_to_date"] == event["cumulative_fees"]
                and amount(event["reserved_cash"], "RESERVATION_INVALID") == 0
                and amount(event["reserved_quantity"], "RESERVATION_INVALID") == 0,
                "VALUATION_EVENT_MISMATCH")
        position_quantity = amount(event["quantity"], "POSITION_QUANTITY_INVALID")
        exported_positions = [(position["instrument_id"], amount(position["quantity"], "POSITION_QUANTITY_INVALID"))
                              for position in row["positions"]]
        require(exported_positions == ([(event["instrument_id"], position_quantity)] if position_quantity else []),
                "VALUATION_POSITION_BINDING_MISMATCH")
        for position in row["positions"]:
            mark = position["mark"]
            require(mark["ref"] == event["quote_id"] and mark["price"] == event["mark_price"]
                    and mark["as_of"] == event["mark_as_of"]
                    and instant(mark["available_at"]) <= instant(row["available_at"]),
                    "VALUATION_MARK_BINDING_MISMATCH")
    report = build_report(ledger, benchmarks)
    return {"normalized_ledger": ledger, "report": report}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("history", type=Path)
    parser.add_argument("--benchmarks", type=Path)
    args = parser.parse_args()
    benchmarks = json.loads(args.benchmarks.read_bytes()) if args.benchmarks else None
    print(json.dumps(build(args.history, benchmarks), ensure_ascii=False, indent=2))
