"""Summarize the independently verified V3 preparation, with no production credit."""
from decimal import Decimal
from pathlib import Path
import shutil

from common import *
from operate import worker


def finalize():
    wait_only=HERE/"checkpoint_rehearsal/RESULT.json"
    rehearsal=read(wait_only)
    need([row["exit"] for row in rehearsal["invocations"]]==[130,0,0],"REAL_NATIVE_CHECKPOINT_TEST")
    pre=HERE/"preflight"
    quick=pre/"QUICK_RESULT.json"
    checker=pre/"CHECKER_RESULT.json"
    q=read(quick)
    b=read(checker)
    need(len(q["cases"])==14 and not q["shared_lock_touched"] and not b["shared_lock_touched"],"LIGHT_SEPARATE_TESTS")
    for ref in q["cases"]:
        c=read(match(ref))
        need(c["exit"]==c["expected_exit"],"EXPECTED_REAL_CODE")
        for kind in ("stdout","stderr"):
            match(c[kind])
    check_run=read(match(b["run"]))
    cold=read(match(b["receipt"]))
    proof_file=match(b["exit"])
    proof=read(proof_file)
    counts=cold["observed"]["counts"]
    changes=cold["observed"]["decoded_business_comparison"]
    need(check_run["exit"]==proof["native_exit"]==proof["supervisor_exit"]==0 and
         counts["structure"]["checked"]==79632 and counts["numeric"]["checked"]==252 and
         counts["structure"]["differences"]==counts["numeric"]["differences"]==0 and
         changes["non_raw_fields_equal"]==79632 and changes["identical_raw_values"]==79629,"COLD_PROOF_FROM_ORIGINAL_SCHEDULER")
    need(not any(p.exists() for p in (ACTIVE,STATE,LIVE,HERE/"invocations")) and not list(SLOTS.iterdir()),
         "NO_FRESH_PRODUCTION_OR_COORDINATOR_SLOT")
    pkg=read(PACKAGE)
    for ref in pkg["pins"]:
        match(ref)
    release=read(RELEASE)
    need(len(release["original_compact_files"])==63 and all(len(g)==7 for g in release["original_compact_files"])
         and read(match(release["original_failure"]))["mismatch_count"]==3,"BASELINE_FAILURE_RETAINED")
    bundle=HERE/"COORDINATOR_HANDOFF.json"
    plan=read(bundle)
    for ref in plan["exact_slot_fields"]["scheduler_controls"]:
        match(ref)
    retro=HERE/"preflight_attempt_001"
    historical_fail=retro/"preflight/original_annual_committed_replay/RESULT.json"
    flat_count=sum(Decimal(item["decimal"])==0 for item in read(EXPECTED)["rows"])
    need(flat_count==64,"INDEPENDENT_FLAT_WINDOW_COVERAGE")
    replay=read(pre/"original_annual_committed_replay/stdout")
    source=read(pre/"sealed_source_adoption/stdout")
    need(replay["resumed"]==1 and replay["published"]==0 and replay["opens"]==[] and source["first"]==source["second"],
         "FINAL_NO_RECALC_OR_PREPARED_REOPEN")
    result=dict(status="PASS",result_scope="launch-ready, isolated native full-year V3 candidate",version=VERSION,
        task_keys=["F03-03"],at=now().isoformat(),production_status="AWAITING_REAL_COORDINATOR_SLOT",
        scope=plan["scope"],formal_keys_added=0,official_writes=0,shared_production_lock_acquired=False,
        current_live_output_exists=False,coordinator_authority_issued=False,
        sha256_refs=dict(package=pin(PACKAGE),request=pin(REQUEST),release=pin(RELEASE),config=pin(CONFIG),
              policy=pin(POLICY),expected=pin(EXPECTED),handoff=pin(bundle),immutable_c39=release["c39"],
              source_window=release["frozen_frame"],original_basis=release["original_basis"],
              v2_fresh=release["v2_fresh"],old_strict_failure=release["original_failure"]),
        steps=[
          dict(command=[str(PY),"-B","-u",str(HERE/"build.py")],exit=0,evidence=pin(HERE/"BUILD.stdout.json")),
          dict(command=[str(PY),"-B","-u",str(HERE/"operate.py"),"build-controls"],exit=0,
               evidence=pin(HERE/"CONTROLS.stdout.json")),
          dict(command=[str(PY),"-B","-u",str(HERE/"preflight.py"),"quick"],exit=0,evidence=pin(quick)),
          dict(command=[str(PY),"-B","-u",str(HERE/"preflight.py"),"checker"],exit=0,evidence=pin(checker)),
          dict(command=[str(PY),"-B","-u",str(HERE/"checkpoint_rehearsal.py")],exit=0,evidence=pin(wait_only)),
          dict(command=[str(PY),"-B","-u",str(HERE/"handoff.py")],exit=0,evidence=pin(bundle))],
        actual_native_readback=dict(original_scheduler=scoped_pin(b["original_scheduler"]),validator=pin(match(b["receipt"])),
             structure=counts["structure"],independent_std=counts["numeric"],independent_exact_flat_windows=flat_count,
             original_fixed_numeric_count=0,fully_decoded_business_fields=changes,worker_exit=proof,
             elapsed_wall_seconds_file_markers=proof_file.stat().st_mtime-proof_file.with_name("worker_launched.json").stat().st_mtime,
             tested_output="already archived V1 shadow fixture, cold checker plus independently predeclared year references",
             native_replay_v2=dict(actual=replay,receipt=pin(pre/"original_annual_committed_replay/RESULT.json")),
             sealed_window_idempotent_adoption=source,terminal_scheduler_checkpoint_fixture=pin(wait_only)),
        prior_rehearsal_failure=dict(actual_exit=read(historical_fail)["exit"],reason="NATIVE_READY_IDENTITY from fixture-only newline drift",
             report=pin(historical_fail),pins_map=pin(retro/"ARCHIVED_PINS.json"),final_replay_exit=0),
        measured_old_machine_seconds=plan["historical_seconds"],resource_limits=plan["resources"],
        unresolved=["Full 192707 year V3 compute and its production checker have not run.",
                   "Coordinator must grant a real time slot, retain the exact shared lock through both native phases and independently read release proof.",
                   "Remaining 2010/03 natives, other PRICE265 axes, formal scope replacement and possible downstream score refresh are separate decisions."],
        no_api=True,price_formula_production_calls_this_stage=0,prepared_price_body_reads_this_stage=0)
    print(encoded(write(HERE/"RESULT.json",result)).decode())


def scoped_pin(ref):
    match(ref)
    return ref


if __name__=="__main__":
    finalize()
