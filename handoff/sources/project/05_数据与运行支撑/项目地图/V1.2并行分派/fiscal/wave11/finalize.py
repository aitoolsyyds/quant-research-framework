"""Seal the terminal wave, preserving an actual reservation failure if it occurs."""
from datetime import datetime
from pathlib import Path
import json
import subprocess

import run_pair as pair

A = pair.A
HOME = pair.HOME
STAGE = pair.STAGING
PROOF = HOME / "VERIFICATION.json"


def main():
    reattach = HOME / "QUEUE_REATTACH.json"
    terminal = HOME / ("queue_reattach.exit" if reattach.exists() else "queue_wait.exit")
    queue_code = int(terminal.read_text())
    if reattach.exists():
        pair.CROSS_PID = A.read(reattach)["native_cross_restart_pid"]
    saved = A.read(STAGE)
    native = {}
    for role in ("compute", "check"):
        p = pair.RUN / f"{role}.exit.json"
        if p.is_file():
            native[role] = dict(data=A.read(p), receipt=A.pin(p))
    if queue_code == 0:
        verified = A.read(PROOF)
        assert verified["status"] == "PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK"
        assert verified["task_id"] == pair.SCOPE and verified["keys"] == pair.KEYS
        assert verified["prespecified_samples"] == 5832 and verified["prespecified_differences"] == 0
        assert len(verified["payload_pins"]) == 896 and len(set(v["data"]["pid"] for v in native.values())) == 2
        assert verified["verification_published_under_shared_flock"] is True
        assert all(v["data"]["exit_code"] == 0 and A.process_identity(v["data"]["pid"]) is None for v in native.values())
        assert verified["official_unchanged"]["official_months"] == 96
        assert verified["official_unchanged"]["official_keys"] == 36960300
    else:
        verified = None
    competitor = subprocess.run(["lsof", "-Fp", str(A.HEAVY)], text=True, capture_output=True, check=False)
    present = [int(line[1:]) for line in competitor.stdout.splitlines() if line.startswith("p")]
    if verified:
        assert not set(present).intersection(v["data"]["pid"] for v in native.values())
    case = "PASS" if verified else "BLOCKED" if queue_code == 75 else "ISSUES"
    control = {"at":A.now(),"lock":str(A.HEAVY),"inode":A.HEAVY.stat().st_ino,"observed_open_holders":present,
               "selected_old_processes":A.ps_members({54806,67237,67240})}
    for p in (54806,67237,67240):
        assert control["selected_old_processes"][p]["os_state"].startswith("T")
    control["selected_old_processes"] = {str(k):v for k,v in control["selected_old_processes"].items()}
    end = HOME / "FINAL_LIVE_CONTROL.json"
    A.save(end,control)
    rel = HOME.relative_to(A.ROOT)
    cmds = [{"command":f'.venv-qlib/bin/python -B -u "{rel}/run_pair.py" stage',
             "exit_code":int((HOME/"stage.exit").read_text()),"log":A.pin(HOME/"stage.log")},
            {"command":f'.venv-qlib/bin/python -B -u "{rel}/run_pair.py" run {A.pin(STAGE)["sha256"]}',
             "exit_code":75,"log":A.pin(HOME/"gate_before_predecessors.log"),"expected":True},
            {"command":f'.venv-qlib/bin/python -B -u "{rel}/queue_wait.py" {A.pin(STAGE)["sha256"]}',
              "exit_code":int((HOME/"queue_wait.exit").read_text()),"log":A.pin(HOME/"queue_wait.log")}]
    if reattach.exists():
        cmds.append({"command":f'.venv-qlib/bin/python -B -u "{rel}/reattach_wait.py" {A.pin(STAGE)["sha256"]}',
                     "exit_code":queue_code,"log":A.pin(HOME/"queue_reattach.log")})
    linked = [HOME / name for name in ("README.md","PREPARATION_RESULT.json","STAGING.json","run_pair.py","readback.py",
              "queue_wait.py","reattach_wait.py","QUEUE_REATTACH.json","INITIAL_WAITER_IDENTITIES.json",
              "queue_reattach.log","queue_reattach.exit","QUEUE_REATTACH_NATIVE_READBACK.json","PROCESS_IDENTITY_ROLES.json","DAILY6_HANDOFF.json","DAILY6_FISCAL_BLOCKED.json","PREDECESSOR_FAILURE.json","readback.pre-daily-scope.py","finalize.py","stage.log","stage.exit","queue.initial.json","gate_before_predecessors.log",
              "gate_before_predecessors.exit","test_priority.py","test_priority.log","test_priority.exit","queue_wait.exit","queue_wait.log","FINAL_LIVE_CONTROL.json","VERIFICATION.json")]
    linked += [pair.RUN / name for name in ("admission.json","final_live_readback.json","compute.launch.json",
              "compute.identity.json","compute.exit.json","check.launch.json","check.identity.json","check.exit.json",
              "compute.log","check.log","independent_comparison.json")]
    linked += [pair.OUT / name for name in ("attempt.json","ledger.jsonl","RESULT_READY.json","result.json")]
    linked += [pair.CROSS / "QUEUE_BLOCKER.json", pair.CROSS / "RESULT.json"]
    refs = [A.pin(path) for path in linked if path.is_file()]
    queue_facts = A.read(PROOF)["predecessors"] if verified else pair.prerequisites()
    result = {"status":case,"stage":"FISCAL162 201712/201801 isolated production and frozen B comparison",
              "at":datetime.now().astimezone().isoformat(),"scope":pair.SCOPE,
              "working_directory":str(A.ROOT),"write_scope":str(HOME),
              "controller_chat":"REF_REDACTED",
              "worker_chat":"REF_REDACTED",
              "clickup_keys":["02:F03-03"],"clickup_task_id":"14znrcgtw53",
              "commands":cmds,"deliverables":refs,"queue_admission":queue_facts,
              "fresh_staging":A.pin(STAGE),"earliest_candidate":saved["baseline"],
              "prepared_approved":saved["planned_io"],"v2_expected_months":saved["expected"],
              "distinct_native_wait_receipts":native,
              "business_evidence":None if not verified else {"verification":A.pin(PROOF),"months":verified["structure"],
                  "keys":verified["keys"],"prespecified_samples":verified["prespecified_samples"],
                  "prespecified_differences":verified["prespecified_differences"],
                  "payloads_sha256_verified":len(verified["payload_pins"]),
                  "verification_published_under_shared_flock":True,"actual_read_scope":verified["observed_approved_io"]},
              "final_live_control":A.pin(end),"old_scheduler_writes_or_signals":0,"formal_ledger_writes":0,"clickup_writes":0,
              "remaining":["Controller reviews and posts formal records after independent confirmation."]
                  if verified else ["Wait for actual technical and Cross26 completion. No fresh FISCAL result is recorded by a blocked reservation."]}
    out = HOME / "RESULT.json"
    A.save(out,result)
    for ref in A.read(out)["deliverables"]:
        A.checked(ref)
    print(json.dumps(A.pin(out),ensure_ascii=False))


if __name__ == "__main__":
    main()
