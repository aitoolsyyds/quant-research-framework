"""Bind the original Wave16 publication and process waits without a production lock acquisition."""
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys

HOME=Path(__file__).resolve().parent
WAVE=HOME.parent
sys.path.insert(0,str(WAVE))
import run_pair as r
import fiscal_wave15_readback as original_readback

A=r.A
LIVE=HOME/"LIVE_OBSERVATION.json"
FINAL=HOME/"NATIVE_TERMINAL_READBACK.json"
PROOF=WAVE/"VERIFICATION.json"
WAIT=WAVE/"moderator_native_launch/WAIT.json"
BASELINE=(106,40_761_630)
TERMINAL_FILES=(PROOF,WAIT,r.RUN/"compute.exit.json",r.RUN/"check.exit.json",
                r.RUN/"publication_baseline.json",r.RUN/"final_live_readback.json")


def missing():
    return [str(path) for path in TERMINAL_FILES if not path.is_file()]


def wait_code(wait):
    codes=[wait[k] for k in ("native_exit","exit_code","returncode") if k in wait]
    assert codes and all(type(code) is int and code==codes[0] for code in codes)
    return codes[0]


def evidence():
    live=A.read(LIVE)
    assert live["status"]=="OBSERVED_ORIGINAL_WAVE16_PARENT_AND_COMPUTE_HOLDING_SAME_DESCRIPTOR" and live["scope"]==r.SCOPE
    launch=A.read(A.checked(live["launch"]))
    admission=A.read(A.checked(live["admission"]))
    outer=A.read(WAIT)
    assert outer["source"] in {"ACTUAL_PARENT_WAIT","OWN_SUBPROCESS_WAIT"}
    assert wait_code(outer)==0 and outer["pid"]==launch["pid"]==live["pids"]["parent"]==18322
    assert launch["argv"]==[str(A.PYTHON),"-B","-u",str(r.CODE),"run",admission["staged"]["sha256"],
                            str(WAVE/"CONTROLLER_ORDER.json")]
    expected_order=admission["predecessors"]["controller_order_receipt"]
    assert launch["order"]==expected_order and A.checked(expected_order)==WAVE/"CONTROLLER_ORDER.json"
    stage=A.read(A.checked(admission["staged"]))
    assert admission["predecessors"]["cross26_terminal"]==stage["cross26_terminal"]
    cross=A.read(A.checked(stage["cross26_terminal"]))
    assert cross["original_parent_wait"]==admission["predecessors"]["cross26_parent_wait"]
    assert A.checked(live["october_completed_readback"])==WAVE/"moderator_native_launch/MODERATOR_OCTOBER_COMPLETE.json"
    for key,expected in (("stdout","native.stdout"),("stderr","native.stderr")):
        assert A.checked(outer[key])==WAIT.with_name(expected)
    proof_pin=A.pin(PROOF)
    proof=A.read(A.checked(proof_pin))
    guard_ref=proof["publication_baseline"]
    assert A.checked(guard_ref)==r.RUN/"publication_baseline.json"
    transition=A.read(A.checked(guard_ref))
    assert proof["status"]=="PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK"
    assert proof["verification_published_under_shared_flock"] is True and proof["scope"]==r.SCOPE
    assert proof["shared_lock"]==live["same_inode"]==r.lock_ref()
    assert (admission["lock_device"],admission["lock_inode"])==(proof["shared_lock"]["device"],proof["shared_lock"]["inode"])
    for name,when in (("admitted_progress","admission"),("closing_progress","closing")):
        ref=transition[name]
        assert A.checked(ref)==r.RUN/(name+".json")
        observed=transition[when]["阶段进度百分比_当前.json"]
        assert (ref["bytes"],ref["sha256"])==(observed["bytes"],observed["sha256"])
    assert transition["admitted_progress"]==admission["progress_raw"]
    assert (admission["readback"]["official_months"],admission["readback"]["official_keys"])==BASELINE
    assert (proof["official_unchanged"]["official_months"],proof["official_unchanged"]["official_keys"])==BASELINE
    assert proof["official_unchanged"]==A.read(r.RUN/"final_live_readback.json")
    rerun=original_readback.verify_completed(r,transition)
    public_fields={"verification_published_under_shared_flock","publication_baseline","shared_lock"}
    assert rerun=={k:(rerun["at"] if k=="at" else v) for k,v in proof.items() if k not in public_fields}
    assert A.pin(PROOF)==proof_pin
    native=proof["native"]
    assert set(native)=={"compute","check"} and native["compute"]["pid"]==live["pids"]["compute"]==18479
    assert native["compute"]["pid"]!=native["check"]["pid"]
    assert all(row["exit_code"]==0 and row["ppid"]==launch["pid"] for row in native.values())
    times=[datetime.fromisoformat(s) for s in (launch["at"],native["compute"]["started"],native["compute"]["exited"],
        native["check"]["started"],native["check"]["exited"],proof["at"],outer["at"])]
    assert times==sorted(times)
    tracked={launch["pid"]}|{phase["pid"] for phase in native.values()}
    assert A.process_identity(launch["pid"])!=tuple(live["processes"][str(launch["pid"])])
    assert all(A.process_identity(row["pid"])!=(row["pgid"],row["start_identity"]) for row in native.values())
    res=r.resources()
    assert tracked.isdisjoint(res["open_descriptor_pids"]) and not res["lock_acquisition_attempted"]
    assert proof["prespecified_samples"]==5832 and proof["prespecified_differences"]==0 and proof["keys"]==773388
    assert len(proof["payload_pins"])==896 and set(proof["commit_pins"])==set(r.PERIODS)
    assert all(len(proof["commit_pins"][p])==64 for p in r.PERIODS)
    assert all(m["independent_cases"]==2916 and m["difference_count"]==0 for m in proof["independent_month_reports"].values())
    assert proof["all_keys_independent_arithmetic"] is proof["strict_publication_PIT_verified"] is False
    assert {m:proof["independent_month_reports"][m]["keys"] for m in r.PERIODS}=={"201810":387180,"201811":386208}
    return {"status":"PASS_ACTUAL_WAVE16_NATIVE_PUBLICATION_TERMINAL_AND_READBACK","at":A.now(),
        "scope":r.SCOPE,"staging":A.pin(r.STAGING),"production_verification":proof_pin,"native":native,
        "parent_actual_wait":A.pin(WAIT),"parent_exit_code":0,"parent_live_identity":A.pin(LIVE),
        "published_under_same_inode":proof["shared_lock"],"same_inode_wave15_closed":True,
        "wave_pids_absent_from_same_inode":sorted(tracked),"remaining_same_inode_openers":res["open_descriptor_pids"],
        "actual_cross26_predecessor":stage["cross26_terminal"],"prior_independent_october_readback":live["october_completed_readback"],
        "observer_never_opened_or_acquired_production_lock":True,"actual_admission":live["admission"],
        "publication_baseline":guard_ref,"closing_readback":A.pin(r.RUN/"final_live_readback.json"),
        "keys":proof["keys"],"committed_buckets":{p:len(proof["commit_pins"][p]) for p in r.PERIODS},
        "parquet_files":len(proof["payload_pins"]),"fixed_samples":proof["prespecified_samples"],
        "fixed_differences":proof["prespecified_differences"],"frozen_io":proof["observed_approved_io"]}


def check():
    if FINAL.is_file():
        data=A.read(FINAL)
        assert data["scope"]==r.SCOPE and data["same_inode_wave15_closed"] and data["parent_exit_code"]==0
        assert A.checked(data["production_verification"])==PROOF and A.checked(data["parent_actual_wait"])==WAIT
        return A.pin(FINAL),data["production_verification"]
    data=evidence()
    A.save(FINAL,data)
    return A.pin(FINAL),data["production_verification"]


if __name__=="__main__":
    if WAIT.is_file() and wait_code(A.read(WAIT))!=0:
        print(json.dumps({"status":"ORIGINAL_OUTER_PARENT_FAILED","native_exit":wait_code(A.read(WAIT)),
                          "parent_wait":A.pin(WAIT),"remaining_missing_evidence":missing()},ensure_ascii=False))
        raise SystemExit(1)
    absent=missing()
    if absent:
        print(json.dumps({"status":"WAITING_FOR_REAL_REQUIRED_TERMINALS","missing":absent},ensure_ascii=False))
        raise SystemExit(75)
    print(json.dumps(check(),ensure_ascii=False))
