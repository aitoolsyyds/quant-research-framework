"""Reconcile the actual Wave 7 execution without altering its preparation receipt."""
from pathlib import Path
import json
import sys

import run_wave7 as wave

prior,E,WORK=wave.prior,wave.E,wave.WORK
from finalize import batch


def main():
    initial=prior.read(WORK/"RESULT.json")
    assert initial["status"]=="PASS" and initial["new_produced_keys"]==0
    assert initial["runtime_status"]=="QUEUED_NO_LOCK_ATTEMPT_NO_PRODUCTION"
    admission_path=WORK/"RUNTIME_ADMISSION.json"
    admission=prior.read(admission_path)
    assert admission["production_order_cleared"] and admission["daily_guard_bypassed"] is False
    for k in ("monthly_43_2013_independent_receipt","daily_50_2023_later_success",
              "fiscal_201710_201711_result","technical_original_release"):
        ref=admission[k]
        assert prior.pin(Path(ref["path"]))==ref
    original_failure=admission["daily_50_2023_original_path_refusal"]
    for ref in (original_failure["exit"],original_failure["log"]):
        assert prior.pin(Path(ref["path"]))==ref
    journal=WORK/"TRIALS.jsonl"
    rows=[json.loads(x) for x in journal.read_bytes().splitlines()]
    lock,=(x for x in rows if x["event"]=="LOCK_ACQUIRED")
    assert rows[-1]["event"]=="LEAVING_LOCK_CONTEXT"
    assert (admission["device"],admission["inode"])==(lock["device"],lock["inode"])
    exit_path=WORK/"EXECUTION_SUPERVISOR_EXIT.json"
    supervisor=prior.read(exit_path)
    assert supervisor["pid"]==lock["pid"] and isinstance(supervisor["exit_code"],int)
    handoff_path=WORK/"EXECUTION_LOCK_HANDOFF.json"
    handoff=prior.read(handoff_path)
    assert handoff["former_supervisor_pid"]==lock["pid"]
    assert (handoff["device"],handoff["inode"])==(lock["device"],lock["inode"])
    active=prior.process_identity(lock["pid"])
    assert active!=tuple(lock["identity"])
    st=prior.LOCK.stat()
    assert (st.st_dev,st.st_ino)==(lock["device"],lock["inode"])
    cases=[batch(n) for n in wave.launch.CANDIDATES]
    assert all(r["original_samples_checked"]==0 for r in cases)
    new=sum(r["committed_keys"] for r in cases)
    valid=sum(r["independently_checked_keys"] for r in cases)
    all_candidates_pass=all(r["state"]=="PASS" for r in cases)
    complete=all_candidates_pass and supervisor["exit_code"]==0
    assert supervisor["exit_code"]!=0 or all_candidates_pass
    if complete:
        assert new==valid==159264
        assert any(r["event"]=="ALL_READ_BACK" for r in rows)
        assert all(r["committed_blocks"]==63 and r["full_structure_differences"]==0 for r in cases)
    for n in wave.launch.CANDIDATES:
        wave.no_duplicate(n)
    anchor=prior.read(wave.WAVE6/"RESULT.json")["local_coverage"]
    scope=prior.read(Path(initial["frozen_target"]["path"]))["targets"]
    advanced={r["native"] for r in cases if r["state"]=="PASS"}
    verified=set(anchor["verified_natives"])|advanced
    missing=set(map(int,scope))-verified
    eligible=sum(316*len(days) for days in scope.values())
    remaining=sum(316*len(scope[str(n)]) for n in missing)
    assert eligible==2877496 and eligible-remaining==anchor["verified_keys"]+valid
    current=wave.launch.ledger()
    assert current["complete_bucket_year_already_posted"] is False
    dest=WORK/"EXECUTION_RESULT.json"
    result=dict(
        status="PASS" if complete else ("ISSUES" if new else "BLOCKED"),
        scope_id=prior.SCOPE_ID,scope="PRICE265 wave7 original queue order; two structure-only native-years",
        task_keys=["F03-03","02:F03-03"],clickup_task_id="14znrcgtw53",at=wave.now(),
        prior_staging_result=prior.pin(WORK/"RESULT.json"),
        admission=prior.pin(admission_path),actual_activation=lock["command"],
        finalization=list(sys.orig_argv),journal=prior.pin(journal),same_lock=lock,
        supervisor_exit=supervisor,supervisor_exit_evidence=prior.pin(exit_path),
        lock_handoff=handoff,lock_handoff_evidence=prior.pin(handoff_path),
        terminal=rows[-1],errors=[x for x in rows if x["event"]=="ERROR"],
        daily_first_preflight_exit=1,daily_later_original_native_check_pass=True,
        monthly_original_B_independent_pass=True,
        new_produced_keys=new,new_structurally_verified_keys=valid,
        new_original_numeric_samples=0,original_archive_opens=0,batches=cases,
        bucket=dict(verified_native_years=sorted(verified),verified_keys=eligible-remaining,
                    target_native_years=38,target_keys=eligible,remaining_native_years=sorted(missing),
                    remaining_keys=remaining,all_original_samples_covered_previously=56),
        current_formal_ledger_readback=current,formal_bucket_years_added=0,formal_keys_added=0,
        own_official_write=False,whole_bucket_year_complete=False,
        pending=["Main-chat independent acceptance and single-point adoption",
                 "Remaining 2010/03 native-years under frozen eligibility and data authorization",
                 "Independent arithmetic outside the 56 original prescribed key samples"],
        outputs=[prior.pin(p) for p in sorted(WORK.rglob("*")) if p.is_file() and p!=dest],
    )
    prior.write(dest,result)
    reread=prior.read(dest)
    assert reread["new_structurally_verified_keys"]==valid
    print(json.dumps(dict(status=reread["status"],new=valid,total=reread["bucket"]["verified_keys"],
                         remaining=len(missing),sha256=prior.pin(dest)["sha256"])))
    return 0 if complete else 1


if __name__=="__main__":
    sys.exit(main())
