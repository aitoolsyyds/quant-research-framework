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
    assert history["rebase"]["actual_daily_axis_retained"]
    for trial in history["trials"]:
        wait=a.read(a.checked(trial["original_crash"]))
        assert wait["actual_signal"]=="SIGKILL" and wait["exit_code"]==-signal.SIGKILL
        trigger=a.read(a.checked(wait["trigger"]))
        assert trigger["pid"]==wait["pid"] and trigger["signal"]==int(signal.SIGKILL)
    base={"scope":pair.TASK,"periods":list(pair.PERIODS),"at":a.now(),"clickup_task_keys":["02:F03-03"],
          "actual_runs":commands,"live_original_parent_and_inode":a.pin(native.LIVE),
          "historical_actual_transaction_rehearsal":a.pin(pair.HISTORY),
          "expected_formal_counts":{"before":{"months":106,"keys":40_761_630},
              "after":{"months":108,"keys":41_535_018},"pair_structure_keys":773388,"fixed_samples":5832},
          "formal_ledger_written":False,"shared_production_lock_opened_or_acquired":False,
          "original_attempt_restarted":False,"original_staging":a.pin(r.STAGING)}
    if sys.argv[1:]==["pending"]:
        needed=native.missing()
        assert needed
        base.update(status="BLOCKED",disposition="WAITING_FOR_ACTUAL_WAVE16_TERMINALS",missing_original_receipts=needed,
                    historical_role_only=True,formal_command_available=False)
        return pair.save(home/"PENDING.json",base)
    assert not sys.argv[1:] and set(commands)=={"historical","native_first","native_terminal","review"}
    observed=a.read(native.FINAL)
    review=a.read(pair.REVIEW)
    bound=a.pin(pair.BINDING)
    review_ref=a.pin(pair.REVIEW)
    assert observed["status"]=="PASS_ACTUAL_WAVE16_NATIVE_PUBLICATION_TERMINAL_AND_READBACK"
    assert observed["keys"]==773388 and observed["fixed_samples"]==5832 and observed["fixed_differences"]==0
    assert observed["committed_buckets"]==dict.fromkeys(pair.PERIODS,64) and observed["parquet_files"]==896
    assert observed["same_inode_wave15_closed"] and observed["parent_exit_code"]==0
    assert review["status"]=="PASS_ORIGINAL_JOURNAL_PRIVATE_ACTUAL_WAVE16_REHEARSAL"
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
    launch=[*python,str(home/"accept_pair.py"),"post",bound["sha256"],review_ref["sha256"]]
    base.update(status="PASS",actual_native_terminal=a.pin(native.FINAL),actual_production_verification=observed["production_verification"],
        actual_native_exits=observed["native"],actual_outer_wait=observed["parent_actual_wait"],
        closed_same_inode=observed["published_under_same_inode"],actual_journal_rehearsal=review_ref,
        actual_adoption_binding=bound,candidate_driver=a.pin(home/"accept_pair.py"),native_readback_code=a.pin(home/"native_receipt.py"),
        verified={"buckets":128,"parquets":896,"structure_keys":773388,"fixed_samples":5832,"fixed_differences":0,
                  "prior_fiscal_count_from_admission":106,"original_events_and_progress_replaced_after_actual_SIGKILL":True,
                  "three_file_journal_conflict_rejected":True,"repeat_added":0,"other_family_axes_preserved":True},
        controller_formal_command={"argv":launch,"shell":join(launch),"cwd":str(a.ROOT),
            "empty_until_controller_post":str(home/"FORMAL_ACCEPTANCE.json"),"executed_here":False},
        first_history_attempt={"exit":a.pin(home/"historical.attempt1.exit"),"log":a.pin(home/"historical.attempt1.log"),
            "correction":"Resolve reused transaction helpers from the actual underlying Wave14 module, as Wave15 did."},
        remaining=["Controller independently reviews these exact receipts and posts once through the original formal writer.",
                   "Fixed-sample arithmetic is verified. Actual vendor publication time and arithmetic for every key remain outside acceptance."])
    return pair.save(home/"RESULT.json",base)


if __name__=="__main__":
    print(json.dumps(main(),ensure_ascii=False))
