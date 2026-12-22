"""Assemble the read-only Wave13 observer handoff from preserved original receipts."""
import json
from pathlib import Path

import observe_existing as observed

R, A = observed.p, observed.A
HOME = Path(__file__).resolve().parent


def pin_if_present(path):
    return A.pin(path) if path.is_file() else None


def local_command(script, stem, *args):
    exit_path = HOME/f"{stem}.exit"
    return {"argv":[str(A.PYTHON),"-B","-u",str(HOME/script),*args],"log":pin_if_present(HOME/f"{stem}.log"),
            "exit":int(exit_path.read_text()) if exit_path.is_file() else None,
            "exit_receipt":pin_if_present(exit_path)}


def actual_phase(phase):
    term = R.RUN/f"{phase}.exit.json"
    launch = R.RUN/f"{phase}.launch.json"
    if not term.is_file():
        return {"exit":None,"launch":pin_if_present(launch),"wait":None}
    wait = A.read(term)
    return {"argv":wait["argv"],"pid":wait["pid"],"exit":wait["exit_code"],"source":wait["source"],
            "launch":A.pin(launch),"wait":A.pin(term),"log":pin_if_present(R.RUN/f"{phase}.log")}


def main():
    watch = local_command("observe_existing.py","observe","--wait","3600")
    verify = local_command("verify_terminal.py","terminal_verify")
    next_command = local_command("prepare_next.py","prepare_next")
    next_path = HOME/"NEXT_CANDIDATE.json"
    next_candidate = A.read(next_path) if next_path.is_file() else None
    if next_candidate:
        assert next_command["exit"]==0 and next_candidate["keys"]==765450
        assert next_candidate["fixed_b_cases"]==5832 and not next_candidate["production_started"]
    actual = {phase:actual_phase(phase) for phase in ("compute","check")}
    final = HOME/"FINAL_VERIFICATION.json"
    body = A.read(final) if final.is_file() else None
    passed = bool(body and watch["exit"] == verify["exit"] == 0 and all(x["exit"]==0 for x in actual.values()))
    if passed:
        assert body["scope"]==R.SCOPE and body["keys"]==757026 and body["parquet_files"]==896
        assert body["committed_buckets"]==dict.fromkeys(R.PERIODS,64)
        assert sum(x["keys"] for x in body["fixed_sample_readback"].values())==5832
        assert body["prespecified_differences"]==0 and body["this_attempt_released_shared_lock"]
    outer_wait_path = R.HOME/"MODERATOR_PARENT_WAIT.json"
    lock_probe_path = R.HOME/"MODERATOR_LOCK_RELEASE_PROBE.json"
    outer = None
    if outer_wait_path.is_file() and lock_probe_path.is_file():
        wait = A.read(outer_wait_path)
        assert body and wait["pid"]==observed.PARENT and wait["source"]=="OWN_SUBPROCESS_WAIT" and wait["exit_code"]==0
        assert wait["identity"]==body["parent_identity"]["identity"]
        assert wait["phases"]=={phase:item["wait"] for phase,item in actual.items()}
        assert wait["completion"]==body["final_live_readback"]
        original_session = A.read(A.checked(wait["work_session"]))
        assert original_session["exit_code"]==0 and body["production_verification"]["sha256"] in original_session["stdout"]
        probe = A.read(lock_probe_path)
        assert probe["native_parent_wait"]==A.pin(outer_wait_path)
        assert {k:probe[k] for k in body["lock"]}==body["lock"] and probe["acquired"] and probe["closed"]
        outer = {"exit":wait["exit_code"],"original_wait":A.pin(outer_wait_path),
                 "original_work_session":wait["work_session"],"controller_lock_release":A.pin(lock_probe_path)}
    deliverables = {name:pin_if_present(HOME/name) for name in (
        "OBSERVED_START.json","TERMINAL_OBSERVATION.json","FINAL_VERIFICATION.json",
        "observe_existing.py","verify_terminal.py","assemble_result.py","NEXT_CANDIDATE.json","prepare_next.py","NEXT_NATIVE_PREFLIGHT_EXIT.json")}
    result = {"at":A.now(),"status":"PASS" if passed else "ISSUES","scope":R.SCOPE,
              "clickup_keys":["02:F03-03"],"clickup_task_id":"14znrcgtw53","controller_chat":"REF_REDACTED",
              "deliverables":deliverables,"executed_local_commands":[watch,verify,next_command],"observed_production_commands":actual,
              "actual_admission":A.pin(R.RUN/"admission.json"),"stage":A.pin(R.STAGING),
              "original_verification":pin_if_present(R.HOME/"VERIFICATION.json"),
              "business_evidence":None if body is None else {
                  "keys":body["keys"],"months":body["structure"],"committed_buckets":body["committed_buckets"],
                  "parquet_files":body["parquet_files"],"fixed_B_cases":body["fixed_sample_readback"],
                  "fixed_B_differences":body["prespecified_differences"],
                  "official_baseline":body["official_baseline_from_runner"],
                  "same_lock_released":body["this_attempt_released_shared_lock"]},
              "outer_supervisor":{"pid":observed.PARENT,"observed_disappearance":bool(body),"controller_native_result":outer},
              "next_candidate":None if next_candidate is None else {k:next_candidate[k] for k in ("target","keys",
                 "fixed_b_cases","ready_for_activation","current_attempt_official_at_check","new_native_preflight")},
              "effects":{"new_compute_started":False,"flock_acquired":False,"official_written":False,
                         "clickup_written":False,"old_pids_signaled":False},
              "remaining":["controller independently reviews and adopts via the formal three-file journal",
                           "whole-axis independent arithmetic and actual publication PIT were not part of the frozen check"]}
    path = HOME/"RESULT.json"
    A.save(path,result)
    assert A.read(path)==result
    print(json.dumps(A.pin(path),ensure_ascii=False))
    return 0 if passed else 1


if __name__=="__main__":
    raise SystemExit(main())
