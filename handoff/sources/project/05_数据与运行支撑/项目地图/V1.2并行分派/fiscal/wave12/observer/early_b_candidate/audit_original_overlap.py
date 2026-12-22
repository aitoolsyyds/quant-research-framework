"""Compare the controller's original overlap trial to the already-produced standard B."""
from datetime import datetime
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import observe_existing

r, a = observe_existing.p, observe_existing.A
PILOT = r.HOME.parent/"moderator_201802_overlap"
EARLY = PILOT/"MODERATOR_FEBRUARY_INDEPENDENT_OVERLAP.json"
PERIOD = "201802"


def main():
    supervisor = a.read(HERE.parent/"FINAL_VERIFICATION.json")
    assert supervisor["status"] == "PASS_NATIVE_TERMINAL_AND_READONLY_VERIFICATION"
    proof = a.read(a.checked(supervisor["production_verification"]))
    stage = a.read(a.checked(proof["staged"]))
    main_trial = a.read(EARLY)
    assert main_trial["scope"] == proof["scope"] and main_trial["producer_pid"] == proof["native"]["compute"]["pid"]
    assert main_trial["producer_same_process_before_and_after"]
    assert main_trial["march_commits_before"] == 2 and main_trial["march_commits_after"] == 10
    assert main_trial["status"] == "PASS_ONE_FROZEN_MONTH_READONLY_COMPARISON"
    assert datetime.fromisoformat(proof["native"]["compute"]["started"]) < (
        datetime.fromisoformat(main_trial["at_start"])) < datetime.fromisoformat(main_trial["at_finish"]) < (
        datetime.fromisoformat(proof["native"]["compute"]["exited"]))
    assert main_trial["checker_pid"] not in {n["pid"] for n in proof["native"].values()}
    original = a.read(a.checked(proof["check_report"]))
    month = proof["independent_month_reports"][PERIOD]
    assert month == original["results"][PERIOD] == main_trial["independent_result"]
    assert month["keys"] == 376488 and month["independent_cases"] == 2916 and month["difference_count"] == 0
    assert proof["expected"][PERIOD] == stage["expected"][PERIOD]
    assert main_trial["february_commit_pins"] == proof["commit_pins"][PERIOD]
    pins = [v for v in proof["payload_pins"] if Path(v["path"]).is_relative_to(r.OUT/f"period={PERIOD}")]
    assert len(pins) == 448 and len(main_trial["february_commit_pins"]) == 64
    assert "early_b_code" not in stage and "early_b_selection" not in original
    output = HERE/"ORIGINAL_NATIVE_OVERLAP_READBACK.json"
    a.save(output, {"status": "PASS_REAL_PILOT_SAME_FULL_MONTH_AND_NATIVE_B_RESULT", "scope": r.SCOPE,
           "period": PERIOD, "pilot": a.pin(EARLY), "pilot_code": a.pin(PILOT/"check_february.py"),
           "native_pair_readback": a.pin(HERE.parent/"FINAL_VERIFICATION.json"),
           "native_original_check_report": proof["check_report"], "staged_policy": stage["policy"],
           "fixed_sample_body": stage["expected"][PERIOD]["expected_rows"], "same_bucket_commits": 64,
           "already_readback_payloads": len(pins), "same_independent_result": month,
           "eligible_for_retroactive_production_reuse": False,
           "reason": "current original was staged without the opt-in code, native early launcher and wait bindings"})
    print(a.pin(output))


if __name__ == "__main__":
    main()
