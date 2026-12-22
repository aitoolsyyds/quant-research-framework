"""Independently compare immutable February outputs while March continues."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import resource
import sys

HOME = Path(__file__).resolve().parent
sys.path.insert(0, str(HOME.parent / "wave12"))
import run_pair as run

A = run.A
PERIOD = "201802"


def main():
    staged = A.read(run.STAGING)
    status = A.read(run.RUN / "compute.identity.json")
    producer = status["pid"]
    identity = (status["pgid"], status["start_identity"])
    assert A.process_identity(producer) == identity
    feb = run.OUT / f"period={PERIOD}"
    march = run.OUT / "period=201803"
    pins = {i: A.pin(feb / f"bucket={i:02}" / "commit.json") for i in range(64)}
    other_before = len(list(march.glob("bucket=*/commit.json")))
    start = datetime.now(timezone.utc).isoformat()
    policy_ref, policy, _, controls = run.frozen_controls()
    assert policy_ref == staged["policy"]
    approved = staged["expected"][PERIOD]
    assert A.pin(A.checked(approved["expected_rows"])) == approved["expected_rows"]
    import pyarrow as pa
    from check_fiscal import compare_month, comparator
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)

    def writes_within_evidence(event, args):
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            assert path.is_relative_to(HOME), f"Comparison attempted a write outside its evidence folder: {path}"
        assert path != A.HEAVY, "Independent read-only check must not take the writer lock"

    sys.addaudithook(writes_within_evidence)
    observed = compare_month(comparator(policy), PERIOD, feb,
                             controls["calculation_plan"]["months"][PERIOD], approved["ready"], pins)
    assert observed["status"] == "PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES"
    assert observed["keys"] == 376488 and observed["independent_cases"] == 2916
    assert observed["difference_count"] == 0
    assert {i: A.pin(feb / f"bucket={i:02}" / "commit.json") for i in range(64)} == pins
    other_after = len(list(march.glob("bucket=*/commit.json")))
    state = A.process_identity(producer)
    assert state == identity
    path = HOME / "MODERATOR_FEBRUARY_INDEPENDENT_OVERLAP.json"
    payload = dict(status="PASS_ONE_FROZEN_MONTH_READONLY_COMPARISON", scope=run.SCOPE,
                   at_start=start, at_finish=datetime.now(timezone.utc).isoformat(),
                   checker_pid=os.getpid(), check_peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                   producer_pid=producer, producer_same_process_before_and_after=True,
                   march_commits_before=other_before, march_commits_after=other_after,
                   february_commit_pins=list(pins.values()), independent_result=observed,
                   prior_exit_required_for_official_paired_acceptance=True,
                   original_production_written=False, formal_ledger_written=False)
    with path.open("x") as receipt:
        receipt.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
        receipt.flush()
        os.fsync(receipt.fileno())
    assert A.read(path) == payload
    print(json.dumps(dict(evidence=A.pin(path), keys=observed["keys"], fixed=observed["independent_cases"],
                          differences=observed["difference_count"], march_before=other_before, march_after=other_after),
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
