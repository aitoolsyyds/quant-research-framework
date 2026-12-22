"""Read back actual Wave 8 terminal evidence without touching the preparation receipt."""
import json
from pathlib import Path
import sys

import prepare as p
from finalize import batch

DEST = p.WORK / "EXECUTION_RESULT.json"


def finalize(arithmetic_exit):
    if DEST.exists():
        raise FileExistsError(DEST)
    staging = p.prior.read(p.RESULT)
    assert staging["status"] == "PASS" and staging["new_structural_keys"] == 0
    files = dict(admission=p.WORK/"EXECUTION_ADMISSION.json",
                 first_process=p.WORK/"EXECUTION_LIVE_NATIVE_LOCK.json", parent_launch=p.WORK/"EXECUTION_LAUNCH.json",
                 parent_exit=p.WORK/"EXECUTION_SUPERVISOR_EXIT.json", journal=p.WORK/"TRIALS.jsonl",
                 independent_plan=p.WORK/"INDEPENDENT_ARITHMETIC_PLAN.json")
    admission = p.prior.read(files["admission"])
    assert p.prior.pin(p.RESULT) == admission["prepared_result"]
    month = p.checked(admission["verified"])
    assert month["status"] == "PASS" and month["scope"] == "month61.33.2012"
    assert p.daily_admission(p.DAY_RESULT) == admission["daily"]
    supervisor = p.prior.read(files["parent_exit"])
    start = p.prior.read(files["parent_launch"])
    assert supervisor["pid"] == start["pid"] and supervisor["identity"] == start["identity"]
    assert supervisor["source"] == "OWN_SUBPROCESS_WAIT"
    rows = [json.loads(line) for line in files["journal"].read_bytes().splitlines()]
    lease, = (r for r in rows if r["event"] == "LOCK_ACQUIRED")
    assert lease["pid"] == supervisor["pid"] and lease["identity"] == supervisor["identity"]
    assert lease["daily_predecessor"] == admission["daily"]
    assert rows[-1]["event"] == "LEAVING_LOCK_CONTEXT"
    assert p.prior.process_identity(lease["pid"]) != tuple(lease["identity"])
    lock = p.lock_state()
    assert (lease["device"],lease["inode"]) == (lock["device"],lock["inode"])
    assert lease["pid"] not in lock["openers"]
    case = batch(p.NATIVE)
    assert case["original_samples_checked"] == 0
    structural_pass = case["state"] == "PASS" and supervisor["exit_code"] == 0
    if structural_pass:
        assert case["committed_blocks"] == 63 and case["independently_checked_keys"] == 79632
        assert case["full_structure_differences"] == 0 and case["original_prepared_parts_opened"] == 12
        assert any(r["event"] == "ALL_READ_BACK" for r in rows) and not any(r["event"] == "ERROR" for r in rows)
    for phase in case["native_phases"]:
        assert phase["pid"] not in lock["openers"]
    supplemental = p.WORK/"independent_arithmetic"
    math_reports = []
    for name, count_key, differences_key in (
        ("VERIFICATION.json","checked_keys","difference_count"),
        ("ROLLING_VERIFICATION.json","count","mismatch_count"),
    ):
        path = supplemental/name
        if path.is_file():
            proof = p.prior.read(path)
            math_reports.append(dict(report=p.prior.pin(path), checks=proof[count_key],
                                     status=proof["status"], mismatches=proof[differences_key],
                                     max_error_by_factor=proof["max_absolute_error_by_factor"]))
    arithmetic_pass = arithmetic_exit == 0
    if arithmetic_pass:
        assert structural_pass and [item["checks"] for item in math_reports] == [2268,3024]
        assert all(item["status"] == "PASS_INDEPENDENT_SUPPLEMENT" and item["mismatches"] == 0 for item in math_reports)
    before = p.checked(staging["prior_execution"])["bucket"]
    still_missing = set(before["remaining_native_years"])
    assert p.NATIVE in still_missing
    if structural_pass:
        still_missing.remove(p.NATIVE)
    checked_total = before["verified_keys"] + case["independently_checked_keys"]
    bucket = dict(verified_keys=checked_total, target_keys=before["target_keys"],
                  remaining_keys=before["target_keys"]-checked_total,
                  verified_natives=before["target_native_years"]-len(still_missing),
                  target_natives=before["target_native_years"], remaining_natives=sorted(still_missing),
                  omitted_historical_formula_verification_is_not_included=True, earlier_original_samples=56)
    formal = p.launch.ledger()
    assert not formal["complete_bucket_year_already_posted"]
    result = dict(
        status="PASS" if structural_pass and arithmetic_pass else ("ISSUES" if case["committed_keys"] else "BLOCKED"),
        at=p.wave.now(), scope=p.prior.SCOPE_ID, native=p.NATIVE, task_keys=staging["task_keys"],
        clickup_task_id=staging["clickup_task_id"], preparatory_result=p.prior.pin(p.RESULT),
        evidence={name:p.prior.pin(path) for name,path in files.items()},
        terminal_supervisor=supervisor, actual_acquisition=lease, former_lease_released=True,
        lock_observed_after_own_release=lock, errors=[r for r in rows if r["event"]=="ERROR"],
        batch=case, new_structurally_checked_keys=case["independently_checked_keys"],
        arithmetic=dict(command=[sys.executable,"-B","-u",str(p.WORK/"independent_arithmetic.py"),"verify"],
                        exit=arithmetic_exit, comparisons=sum(r["checks"] for r in math_reports),
                        difference_count=sum(r["mismatches"] for r in math_reports), receipts=math_reports,
                        frozen_original_samples_checked=0, all_keys_independent_arithmetic=False),
        current_formal_snapshot=formal, formal_bucket_years_added=0, formal_keys_added=0, ledger_writes=0,
        bucket=bucket, original_quote_archive_opens=0, own_clickup_writes=0,
        finalization=list(sys.orig_argv),
        artifacts=[p.prior.pin(file) for file in sorted(p.WORK.rglob("*")) if file.is_file() and file != DEST],
        remaining=["Main-chat independent readback", "26 other 2010/03 security-years if structural verification passed",
                   "Arithmetic outside the checked formulas and historical availability remain unverified"])
    p.prior.write(DEST,result)
    print(json.dumps(dict(status=result["status"],result=p.prior.pin(DEST),new=case["independently_checked_keys"],
                          supplemental=result["arithmetic"]["comparisons"], bucket=bucket),ensure_ascii=False))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(finalize(int(sys.argv[1])))
