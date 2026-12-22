"""Reopen saved Wave23 inputs and outputs without importing its adapter."""
from collections import Counter
from csv import DictReader
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
import json
import subprocess
import sys


PATH = Path(__file__).resolve().parent
ROOT = PATH.parents[4]
PREVIOUS = PATH.parent / "wave21/moderator_readback_1559"
FILES = ("seat_states.json", "packets.json", "reports_04.json", "verification.json")
KEY = "eligible_universe_equal_weight"
CASH = {
    "202012": {"SHARADAR:185751", "SHARADAR:191495"},
    "202101": {"SHARADAR:197133"},
    "202102": {"SHARADAR:124358", "SHARADAR:195389"},
}
HELD = {"SHARADAR:633455", "SHARADAR:633502", "SHARADAR:633512"}


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def main():
    before = {name: digest(PATH / name) for name in FILES}
    run = subprocess.run([sys.executable, "-B", str(PATH / "replay.py")],
                         cwd=ROOT, check=True, capture_output=True, text=True)
    assert before == {name: digest(PATH / name) for name in FILES}
    verification = read(PATH / "verification.json")
    for binding in verification["source_pins"]:
        assert digest(ROOT / binding["path"]) == binding["sha256"]
    states = read(PATH / "seat_states.json")
    reports = read(PATH / "reports_04.json")
    packets = read(PATH / "packets.json")
    scenario = "reconstructed_clock_independent_monthly_unopened_cash_counterfactual"
    baseline = packets["reconstructed_clock_unknowns_retained"]["periods"]
    projected = packets[scenario]["periods"]
    archive = packets["attested_archival_readback_clock"]["periods"]
    with (PREVIOUS / "selected_window_seats.csv").open(encoding="utf-8", newline="") as handle:
        seats = list(DictReader(handle))
    native_counts = {}
    checked_priced = 0
    for idx, (month, count, before_unknown, after_unknown) in enumerate(
            zip(CASH, (2590, 2629, 2680), (18, 28, 22), (16, 27, 20))):
        original = {r["security_id"]: r for r in seats if r["score_month"] == month}
        b = baseline[idx]["member_gross_returns"]
        c = projected[idx]["member_gross_returns"]
        assert len(original) == count
        assert b.keys() == c.keys() == original.keys() == set(archive[idx]["eligibility"]["members"])
        assert archive[idx]["member_gross_returns"] == b
        assert CASH[month] == {s for s in b if b[s] is None and c[s] == "0"}
        assert all(c[s] == b[s] for s in b.keys() - CASH[month])
        assert sum(x is None for x in b.values()) == before_unknown
        assert sum(x is None for x in c.values()) == after_unknown
        assert Fraction(verification["monthly"][idx]["added_cash_budget_usd_exact"]) == Fraction(
            1000 * len(CASH[month]), count)
        priced = [r for r in original.values() if r["outcome"] == "COMPLETE_MODELED_SLOT"]
        total_fees = sum(Fraction(r["buy_fee"]) + Fraction(r["sell_fee"]) for r in priced)
        assert Fraction(projected[idx]["cost_fraction"]) == total_fees / 1000
        for row in priced:
            fees = Fraction(row["buy_fee"]) + Fraction(row["sell_fee"])
            expected = Fraction(row["modeled_return"]) + fees / Fraction(1000, count)
            assert abs(Fraction(c[row["security_id"]]) - expected) < Fraction(1, 10**41)
            checked_priced += 1
        for strategy in reports:
            from_04 = verification["native_04"][strategy]["monthly_native_results"][scenario][idx]
            assert set(from_04["missing_members"]) == {security for security, value in c.items() if value is None}
        native_counts[month] = {"mother": count, "strict_unknown": before_unknown, "scenario_unknown": after_unknown}

    assert checked_priced == 7769
    assert len(states) == 8
    assert {s["security_id"] for s in states if s["side"] == "exit"} == HELD
    for s in states:
        assert s["opening_price"] is s["opening_executable_size"] is None
        assert s["observed_security_return"] is s["frozen_label_return"] is s["actual_broker_cash_available"] is None
        assert s["modeled_fill_units"] == "0"
        if s["side"] == "exit":
            assert Fraction(s["modeled_units_held_at_exit_attempt"]) > 0
            assert s["cash_counterfactual"] is s["terminal_wealth_observed"] is None
            assert projected[1]["member_gross_returns"][s["security_id"]] is None
        else:
            cash = s["cash_counterfactual"]
            expected = Fraction(1000, s["frozen_denominator"])
            assert Fraction(cash["terminal_cash_usd_exact"]) == Fraction(cash["same_unopened_budget_usd_exact"]) == expected
    for strategy, expected in (("Mom12m", "75.86000000"), ("AssetGrowth", "29.48000000")):
        lanes = reports[strategy]
        original = lanes["original_replayed"]
        assert original["net_return_pct"] == expected
        assert original["benchmarks"][KEY]["status"] == "missing"
        assert original["benchmarks"]["market"]["cumulative_net_return_pct"] == "6.28027750"
        assert lanes[scenario]["benchmarks"][KEY]["status"] == "limited"
        assert lanes["attested_archival_readback_clock"]["benchmarks"][KEY]["reason"] == "ELIGIBILITY_NOT_POINT_IN_TIME"
        for report in lanes.values():
            assert report["valuations"] == original["valuations"]
            assert report["benchmarks"]["market"] == original["benchmarks"]["market"]
    receipt = {
        "status": "PASS", "run_exit_code": run.returncode, "replay_stdout": run.stdout.splitlines(),
        "deterministic_outputs": before, "reopened_source_files": len(verification["source_pins"]),
        "independently_recomputed_priced_existing_slots": checked_priced,
        "state_counts": dict(Counter(s["disposition"] for s in states)),
        "coverage": native_counts, "native_04_reports_read_back": sum(len(lanes) for lanes in reports.values()),
    }
    (PATH / "readback.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    print("PASS: four byte-identical artifacts, 7769 Fraction recomputations, eight reopened 04 reports.")


if __name__ == "__main__":
    main()
