"""Publish the two-strategy 03 research ledger and its bound SPY comparison."""
import argparse
from datetime import timedelta
from decimal import Decimal
import json
from pathlib import Path

from historical_03_to_04 import LANES, file_sha, market, require
from historical_portal_replay import http_readback, json_file
from history import PortalHistory
from performance import build_report, instant


NETTING = LANES / "execution/wave4"


def run(output):
    source = NETTING / "actual_01"
    verification = json_file(NETTING / "moderator_verification.json")
    require(verification["status"] == "PASS", "NETTING_INDEPENDENT_CHECK_MISSING")
    for name, sha in verification["reproduction_sha256"].items():
        require(file_sha(source / name) == sha, "NETTING_ARTIFACT_CHANGED")
    book = json_file(source / "combined_book.json")
    inputs = json_file(source / "combined_04_ledger_input.json")
    original = json_file(source / "combined_04_report.json")
    baselines = market(original["first_input_complete_at"])
    report = build_report(inputs, baselines)
    require(all(report[key] == original[key] for key in ("valuations", "closing_nav", "fees", "net_return_pct"))
            and report["benchmarks"]["market"]["status"] == "comparable", "COMBINED_REPORT_RECONCILIATION")
    output.mkdir(exist_ok=False)
    path = output / "history.sqlite3"
    store = PortalHistory(path)
    funding = book["research_config"]["initial_cash_per_strategy"]
    strategy_id = "combined:" + "+".join(sorted(funding))
    settings = dict(account_id=book["account_id"], strategy_id=strategy_id, currency=book["currency"],
                    budget=str(sum(Decimal(value) for value in funding.values())), max_positions=20,
                    max_order_qty="1000")
    store.save_draft("combined-draft", settings)
    store.activate("combined-active", "combined-draft")
    last_id = inputs["source_ledger_id"]
    run_id = "history-" + last_id
    started = store.start_run(run_id, book["account_id"], strategy_id, store.now(),
                              source_run_id=last_id, historical_replay=True)
    publication = store.publish(run_id, inputs, book, baselines)
    available = publication["feedback_available_at"]
    before = (instant(started["started_at"]) - timedelta(microseconds=1)).isoformat()
    old = http_readback(path, run_id, available, before)
    new = http_readback(path, run_id, available, before)
    history, feedback, earlier = new
    require(old == new and history["performance"] == report and history["original_ledger"] == book
            and feedback["feedback"]["report_id"] == report["report_id"]
            and earlier == {"status": "not_yet_available"}, "COMBINED_PORTAL_READBACK_CHANGED")
    receipt = dict(status="PASS_COMBINED_RESEARCH_HISTORY_AND_FEEDBACK", publication=publication,
                   before_publication=earlier, feedback=feedback, history=history,
                   strategy_ids=sorted(funding), source_verification_sha256=file_sha(NETTING / "moderator_verification.json"))
    (output / "portal_receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(dict(status=receipt["status"], closing_nav=report["closing_nav"], fees=report["fees"],
                          historical_combined=report["net_return_pct"],
                          spy=report["benchmarks"]["market"]["cumulative_net_return_pct"])))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output", type=Path)
    run(p.parse_args().output)
