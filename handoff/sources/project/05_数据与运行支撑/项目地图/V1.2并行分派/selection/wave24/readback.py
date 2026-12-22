"""Independently read saved coverage and verify it against the frozen Wave21 seats."""
from collections import Counter, defaultdict
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
import csv
import json
import subprocess
import sys


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
W21 = HERE.parent / "wave21/moderator_readback_1559"
FILES = ("seat_reconciliation.json", "UNRESOLVED_SEATS.csv", "benchmark_packets.json", "reports_04.json",
         "verification.json")
BASE = "reconstructed_clock_unknowns_retained"
UNIFIED = "research_cash_receivables_smtx_and_unopened_cash_counterfactual"
ARCHIVE = "attested_archival_readback_clock"
KIND = "eligible_universe_equal_weight"


def load(name):
    return json.loads((HERE / name).read_text(encoding="utf-8"))


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def main():
    targets = {f: digest(HERE / f) for f in FILES}
    run = subprocess.run([sys.executable, "-B", str(HERE / "merge_research.py")], cwd=ROOT,
                         check=True, capture_output=True, text=True)
    assert targets == {f: digest(HERE / f) for f in FILES}
    with (W21 / "selected_window_seats.csv").open(encoding="utf-8", newline="") as handle:
        original = {(r["score_month"], r["security_id"]): r for r in csv.DictReader(handle)}
    states = load("seat_reconciliation.json")
    verify = load("verification.json")
    packets = load("benchmark_packets.json")
    reports = load("reports_04.json")
    assert len(original) == 7899 and len(states) == 68
    assert {(s["score_month"], s["security_id"]) for s in states} == {
        key for key, frozen in original.items() if frozen["outcome"] == "UNKNOWN_SLOT"}
    assert all(s["formal_benchmark_contribution"] is None and s["actual_account_cash_or_settlement_at"] is None
               and not s["original_frozen_label_modified"] for s in states)
    inferred = defaultdict(set)
    residual = set()
    for state in states:
        month, security = state["score_month"], state["security_id"]
        frozen = original[month, security]
        assert state["frozen_denominator"] == int(frozen["parent_denominator"])
        assert state["frozen_membership_cutoff_at"] == frozen["membership_cutoff_utc"]
        assert state["entry_at"] == frozen["entry_at"] and state["exit_at"] == frozen["exit_at"]
        overlay = state["overlay"]
        if overlay is None:
            residual.add((month, security))
            continue
        inferred[month].add(security)
        terminal = Fraction(overlay.get("model_ending_cash_usd_exact", overlay.get("model_ending_cash_usd")))
        terminal += Fraction(overlay.get("model_receivable_usd", "0"))
        budget = Fraction(overlay.get("model_budget_usd_exact", overlay.get("model_budget_usd")))
        expected = (terminal + Fraction(overlay["model_fee_usd"])) / budget - 1
        assert abs(expected - Fraction(overlay["benchmark_model_gross_return"])) < Fraction(1, 10**43)

    with (HERE / "UNRESOLVED_SEATS.csv").open(encoding="utf-8", newline="") as handle:
        csv_rows = list(csv.DictReader(handle))
    assert len(csv_rows) == len(residual) == 47
    assert {(r["score_month"], r["security_id"]) for r in csv_rows} == residual
    assert all(not r["formal_benchmark_contribution"] and r["remaining_closure_evidence"] for r in csv_rows)
    for i, (month, denominator, expected) in enumerate(zip(("202012", "202101", "202102"),
            (2590, 2629, 2680), (16, 18, 13))):
        baseline = packets[BASE]["periods"][i]["member_gross_returns"]
        unified_period = packets[UNIFIED]["periods"][i]
        unified = unified_period["member_gross_returns"]
        frozen_members = {s for m, s in original if m == month}
        assert len(frozen_members) == denominator
        assert set(unified_period["eligibility"]["members"]) == frozen_members == unified.keys() == baseline.keys()
        assert {s for s in baseline if unified[s] != baseline[s]} == inferred[month]
        keys = {s for s, value in unified.items() if value is None}
        assert len(keys) == expected and {(month, s) for s in keys} <= residual
        assert packets[ARCHIVE]["periods"][i]["member_gross_returns"] == unified
        for strategy in reports:
            assert set(verify["native_monthly"][strategy][UNIFIED][i]["missing_members"]) == keys
    for strategy, lanes in reports.items():
        for lane, report in lanes.items():
            assert report["valuations"] == lanes["original"]["valuations"]
            assert report["benchmarks"]["market"] == lanes["original"]["benchmarks"]["market"]
            assert report["benchmarks"][KIND]["status"] == {
                "original": "missing", ARCHIVE: "not_comparable"}.get(lane, "limited")
    for ref in verify["binding_inputs"]:
        assert digest(ROOT / ref["path"]) == ref["sha256"]

    receipt = {
        "status": "PASS", "replay_exit_code": run.returncode, "replay_output": run.stdout.splitlines(),
        "deterministic_output_hashes": targets, "source_hashes_checked": len(verify["binding_inputs"]),
        "original_gap_keys": len(states), "separately_recomputed_overlay_returns": sum(map(len, inferred.values())),
        "unique_still_unknown_seats": len(residual), "unknown_by_period": dict(Counter(m for m, _ in residual)),
        "native_04_strategy_reports_rechecked": sum(map(len, reports.values())),
    }
    (HERE / "readback.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    print("PASS: byte-identical rerun, 21 independent exact returns, all 47 residual keys reproduced.")


if __name__ == "__main__":
    main()
