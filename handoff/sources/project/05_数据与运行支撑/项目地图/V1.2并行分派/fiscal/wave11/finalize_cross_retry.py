"""Publish the one successful fiscal prerequisite envelope for the next daily scope."""
from datetime import datetime
from pathlib import Path
import json
import subprocess

import follow_cross_retry as restart

pair, A, HOME = restart.pair, restart.A, restart.HERE
EXIT = HOME / "queue_recovery.exit"
VERIFIED = HOME / "VERIFICATION.json"
REPORT = HOME / "RESULT_AFTER_CROSS_RETRY.json"


def proof_of_success(bind, exit_ref):
    evidence = A.read(VERIFIED)
    assert evidence["status"] == "PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK"
    assert evidence["scope"] == evidence["task_id"] == pair.SCOPE and evidence["keys"] == 753462
    assert evidence["prespecified_samples"] == 5832 and evidence["prespecified_differences"] == 0
    assert evidence["verification_published_under_shared_flock"] is True
    assert len(evidence["payload_pins"]) == 896 and sum(map(len, evidence["commit_pins"].values())) == 128
    assert evidence["official_unchanged"]["official_months"] == 96
    assert evidence["official_unchanged"]["official_keys"] == 36960300
    admission = A.read(pair.RUN / "admission.json")
    assert evidence["predecessors"] == admission["predecessors"]
    preds = evidence["predecessors"]
    assert preds["cross_retry_binding"] == A.pin(restart.BIND)
    for name in ("cross_retry_terminal", "cross_result", "technical_trace", "daily_result"):
        A.checked(preds[name])
    verifier = A.pin(VERIFIED)
    expected_exit = A.pin(EXIT)
    assert exit_ref == expected_exit and EXIT.read_text().strip() == "0"
    owner = bind["fiscal_waiter"]
    assert A.process_identity(owner["pid"]) is None and A.process_identity(owner["ppid"]) is None
    phases = {}
    switch = datetime.fromisoformat
    for phase in ("compute","check"):
        native = evidence["native"][phase]
        identity = A.read(A.checked(native["identity"]))
        terminal = A.read(A.checked(native["wait"]))
        launch = A.read(A.checked(native["launch"]))
        assert identity["pid"] == launch["pid"] == terminal["pid"] == native["pid"]
        assert identity["ppid"] == owner["pid"] == native["ppid"]
        assert (identity["inherited_lock_device"], identity["inherited_lock_inode"]) == (
            admission["lock_device"], admission["lock_inode"])
        assert terminal["exit_code"] == 0 and terminal["source"] == "OWN_SUBPROCESS_WAIT"
        assert switch(launch["at"]) <= switch(identity["at"]) <= switch(terminal["at"]) <= switch(evidence["at"])
        assert A.process_identity(native["pid"]) is None
        phases[phase] = native
    assert phases["compute"]["pid"] != phases["check"]["pid"]
    assert switch(phases["compute"]["exited"]) <= switch(phases["check"]["started"])
    active = restart.lock_openers()
    release_proven = {owner["pid"], owner["ppid"], phases["compute"]["pid"], phases["check"]["pid"]}.isdisjoint(active)
    assert release_proven
    return {"status":"PASS_FISCAL_REAL_NATIVE_AND_B_TERMINAL","at":A.now(),"scope":pair.SCOPE,
            "queue_exit":expected_exit,"exit_code":0,"fiscal_waiter":owner,"fiscal_waiter_exited":True,
            "verification":verifier,"verified_under_common_flock":True,"shared_lock_released":True,
            "shared_lock":evidence["shared_lock"],"current_lock_openers":active,
            "cross_retry_terminal":preds["cross_retry_terminal"],"cross_result":preds["cross_result"],
            "admission":A.pin(pair.RUN/"admission.json"),"native":phases,
            "structure_keys":753462,"prespecified_samples":5832,"prespecified_differences":0,
            "verified_parquets":896,"formal_ledger_written":False}


def main():
    assert EXIT.is_file(), "the current fiscal waiter is still active"
    exit_ref = A.pin(EXIT)
    code = int(EXIT.read_text())
    prior = A.read(restart.BIND)
    assert A.pin(HOME/"RESULT.json") == prior["previous_fiscal_blocked_result"]
    waiter_gone = A.process_identity(prior["fiscal_waiter"]["pid"]) is None
    assert waiter_gone
    terminal = None
    if code == 0:
        terminal = proof_of_success(prior, exit_ref)
        A.save(restart.SUCCESSOR, terminal)
        assert A.read(restart.SUCCESSOR) == terminal
    baseline = A.read(pair.STAGING)["baseline"]
    current = pair.live()
    assert current["official_months"] == baseline["official_months"] == 96
    assert current["official_keys"] == baseline["official_keys"] == 36960300
    rows = A.ps_members({54806,67237,67240})
    assert all(rows[p]["os_state"].startswith("T") for p in (54806,67237,67240))
    files = ("CROSS_RETRY_BINDING.json","queue_recovery.exit","queue_recovery.log","follow_cross_retry.py",
             "DAILY6_RECOVERY_HANDOFF.json","CROSS_RETRY_VALIDATION_BLOCKER.json","DAILY6_FISCAL_RECOVERY_BLOCKED.json","VERIFICATION.json","DAILY6_FISCAL_TERMINAL.json","STAGING.json",
             "run_pair.py","readback.py","finalize_cross_retry.py","RESULT.json")
    delivered = [A.pin(HOME/name) for name in files if (HOME/name).is_file()]
    for name in ("admission.json","compute.log","check.log","compute.launch.json","compute.identity.json",
                 "compute.exit.json","check.launch.json","check.identity.json","check.exit.json","final_live_readback.json"):
        p = pair.RUN/name
        if p.is_file():
            delivered.append(A.pin(p))
    for item in delivered:
        A.checked(item)
    result = {"status":"PASS" if terminal else "BLOCKED" if code==75 else "ISSUES",
              "at":datetime.now().astimezone().isoformat(),"scope":pair.SCOPE,
              "result_if_predecessor_never_succeeded":None if terminal else "No fiscal result is counted on a failed queue/run.",
              "working_directory":str(A.ROOT),"write_scope":str(HOME),"clickup_keys":["02:F03-03"],
              "clickup_task_id":"14znrcgtw53","preserved_prior_result":prior["previous_fiscal_blocked_result"],
              "source_inputs":{"frozen_stage":A.pin(pair.STAGING),"cross_predecessor_binding":A.pin(restart.BIND),
                               "policy":A.read(pair.STAGING)["policy"],"frozen_v2":A.read(pair.STAGING)["expected"]},
              "command":'.venv-qlib/bin/python -B -u "05_数据与运行支撑/项目地图/V1.2并行分派/fiscal/wave11/follow_cross_retry.py" '
                        + A.pin(pair.STAGING)["sha256"],
              "exit_code":code,"exit_receipt":exit_ref,"log":A.pin(HOME/"queue_recovery.log"),
              "deliverables":delivered,"original_official":current,
              "daily6_success":None if not terminal else A.pin(restart.SUCCESSOR),
              "current_predecessor_failure": A.pin(HOME/"CROSS_RETRY_VALIDATION_BLOCKER.json")
                  if (HOME/"CROSS_RETRY_VALIDATION_BLOCKER.json").is_file() else None,
              "successful_native_readback":terminal,"writes_to_official_ledger":0,"old_scheduler_actions":0,
              "clickup_writes":0}
    A.save(REPORT,result)
    print(json.dumps(A.pin(REPORT), ensure_ascii=False))


if __name__ == "__main__":
    main()
