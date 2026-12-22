"""Package only actual native receipts and isolated journal tests for the controller."""
import json
from shlex import join
import signal
import sys

import accept_pair as pair
import native_receipt as native


def main():
    a,home,r=pair.A,pair.HOME,pair.R
    python=[str(a.PYTHON),"-B","-u"]
    commands={}
    for label,program,tail,expected in (
        ("capture_baselines","capture_baselines.py",[],0),
        ("verify_other_axis_advance","verify_other_axis_advance.py",[],0),
        ("historical","accept_pair.py",["history"],0),
        ("native_first","native_receipt.py",[],75),
        ("native_terminal","native_receipt.py",[],0),
        ("review","accept_pair.py",["review"],0),
    ):
        p=home/f"{label}.exit"
        if not p.is_file():
            continue
        code=int(p.read_text())
        assert code==expected
        commands[label]={"argv":[*python,str(home/program),*tail],"exit_code":code,
                         "exit_receipt":a.pin(p),"log":a.pin(home/f"{label}.log")}
    history=a.read(pair.HISTORY)
    assert history["status"]=="PASS_ORIGINAL_JOURNAL_PRIVATE_HISTORICAL_ROLE"
    assert history["tested_original_scope"]==pair.prior.TASK
    assert history["rebase"]["true_108_same_pair_repeat_added"]==0
    assert history["rebase"]["same_scope_conflict_rejected"]=="OCT_EXISTING_EVIDENCE_CONFLICT"
    assert history["rebase"]["actual_108_copy_files_byte_identical_after_repeat_and_conflict"]
    for trial in history["trials"]:
        wait=a.read(a.checked(trial["original_crash"]))
        assert wait["actual_signal"]=="SIGKILL" and wait["exit_code"]==-signal.SIGKILL
        trigger=a.read(a.checked(wait["trigger"]))
        assert trigger["pid"]==wait["pid"] and trigger["signal"]==int(signal.SIGKILL)
    capture=home/"BASELINE_CAPTURE.json"
    latest=a.read(capture)
    advance=home/"LEGIT_OTHER_AXIS_ADVANCE.json"
    advanced=a.read(advance)
    assert latest["status"]=="PASS_TRUE_108_MONTH_COPY_AND_EXACT_ORIGINAL_106_MONTH_PRECURSOR"
    assert advanced["actual_later_slots"]==["other39-daily6.58.2023","month61.33.2016"]
    assert advanced["latest_108_capture"]==a.pin(capture)
    base={"scope":pair.TASK,"periods":list(pair.PERIODS),"at":a.now(),"clickup_task_keys":["02:F03-03"],
          "actual_runs":commands,"live_original_parent_and_inode":a.pin(native.LIVE),
          "historical_actual_transaction_rehearsal":a.pin(pair.HISTORY),
          "formal_108_baseline_capture":a.pin(capture),"actual_other_axis_advance":a.pin(advance),
          "selected_joint_scopes_in_captured_ledger":{k:bool(v) for k,v in latest["selected_other_axis_formal_events"].items()},
          "expected_formal_counts":{"before":{"months":108,"keys":41_535_018},
              "after":{"months":110,"keys":42_303_384},"pair_structure_keys":768366,"fixed_samples":5832},
          "formal_ledger_written":False,"shared_production_lock_opened_or_acquired":False,
          "original_attempt_restarted":False,"original_staging":a.pin(r.STAGING)}
    if sys.argv[1:]==["pending"]:
        needed=native.missing()
        assert needed
        base.update(status="BLOCKED",disposition="WAITING_FOR_ACTUAL_WAVE17_TERMINALS",missing_original_receipts=needed,
                    historical_role_only=True,formal_command_available=False)
        return pair.save(home/"PENDING.json",base)
    assert not sys.argv[1:] and set(commands)=={
        "capture_baselines","verify_other_axis_advance","historical","native_first","native_terminal","review"}
    observed=a.read(native.FINAL)
    review=a.read(pair.REVIEW)
    bound=a.pin(pair.BINDING)
    review_ref=a.pin(pair.REVIEW)
    assert observed["status"]=="PASS_ACTUAL_WAVE17_NATIVE_PUBLICATION_TERMINAL_AND_READBACK"
    assert observed["keys"]==768366 and observed["fixed_samples"]==5832 and observed["fixed_differences"]==0
    assert observed["committed_buckets"]==dict.fromkeys(pair.PERIODS,64) and observed["parquet_files"]==896
    assert observed["same_inode_wave15_closed"] and observed["parent_exit_code"]==0
    assert review["status"]=="PASS_ORIGINAL_JOURNAL_PRIVATE_ACTUAL_WAVE17_REHEARSAL"
    assert review["tested_original_scope"]==pair.TASK and review["real_candidate_binding"]==bound
    assert [row["case"] for row in review["trials"]]==["event","progress","foreign_hash_conflict"]
    for trial in review["trials"]:
        wait=a.read(a.checked(trial["original_crash"]))
        assert wait["actual_signal"]=="SIGKILL" and wait["exit_code"]==-signal.SIGKILL
        trigger=a.read(a.checked(wait["trigger"]))
        assert trigger["pid"]==wait["pid"]==trigger["pgid"] and trigger["signal"]==int(signal.SIGKILL)
    for trial in review["trials"][:2]:
        assert trial["recovered"]==[pair.TASK] and trial["repeat_added"]==0
        assert trial["official_totals_after"]==list(pair.EXPECTED)
    assert review["trials"][2]["all_three_files_unchanged_after_reject"]
    assert review["rebase"]["proved_other_axis_actual_later_slots"]==advanced["actual_later_slots"]
    assert review["rebase"]["new_original_write_uses_latest_snapshot"]
    launch=[*python,str(home/"accept_pair.py"),"post",bound["sha256"],review_ref["sha256"]]
    base.update(status="PASS",actual_native_terminal=a.pin(native.FINAL),actual_production_verification=observed["production_verification"],
        actual_native_exits=observed["native"],actual_outer_wait=observed["parent_actual_wait"],
        closed_same_inode=observed["published_under_same_inode"],actual_journal_rehearsal=review_ref,
        actual_adoption_binding=bound,candidate_driver=a.pin(home/"accept_pair.py"),native_readback_code=a.pin(home/"native_receipt.py"),
        verified={"buckets":128,"parquets":896,"structure_keys":768366,"fixed_samples":5832,"fixed_differences":0,
                  "prior_fiscal_count_from_admission":108,"original_events_and_progress_replaced_after_actual_SIGKILL":True,
                  "three_file_journal_conflict_rejected":True,"repeat_added":0,"other_family_axes_preserved":True},
        controller_formal_command={"argv":launch,"shell":join(launch),"cwd":str(a.ROOT),
            "empty_until_controller_post":str(home/"FORMAL_ACCEPTANCE.json"),"executed_here":False},
        remaining=["Controller independently reviews these exact receipts and posts once through the original formal writer.",
                   "Fixed-sample arithmetic is verified. Actual vendor publication time and arithmetic for every key remain outside acceptance."])
    return pair.save(home/"RESULT.json",base)


if __name__=="__main__":
    print(json.dumps(main(),ensure_ascii=False))
