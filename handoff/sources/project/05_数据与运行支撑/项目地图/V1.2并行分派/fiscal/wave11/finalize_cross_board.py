"""Seal the Board-linked fiscal generation and publish its sole successor receipt."""
from datetime import datetime
from pathlib import Path
import json

import follow_cross_board as owner

pair,A,HOME = owner.pair,owner.A,owner.HERE
EXIT = HOME / "queue_board_readback.exit"
ORIGINAL_EXIT = HOME / "queue_board_owner.exit"
RECOVERY = HOME / "BOARD_READBACK_RECOVERY_VERIFIED.json"
PROOF = HOME / "VERIFICATION.json"
REPORT = HOME / "RESULT_AFTER_CROSS_BOARD.json"


def publish_success(bound, own_exit):
    assert ORIGINAL_EXIT.read_text().strip() == "1"
    recovered = A.read(RECOVERY)
    assert recovered["readback_only"] is True and recovered["scope"] == pair.SCOPE
    assert recovered["proof"] == A.pin(PROOF)
    recovery_start = A.read(A.checked(recovered["started"]))
    assert recovery_start["original_wrapper_exit"] == A.pin(ORIGINAL_EXIT)
    assert recovery_start["no_compute_restarted"] and recovery_start["no_check_restarted"]
    assert A.process_identity(recovery_start["pid"]) is None
    proof = A.read(PROOF)
    assert proof["status"] == "PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK"
    assert proof["scope"] == proof["task_id"] == pair.SCOPE and proof["keys"] == 753462
    assert proof["prespecified_samples"] == 5832 and proof["prespecified_differences"] == 0
    assert len(proof["payload_pins"]) == 896 and sum(map(len,proof["commit_pins"].values())) == 128
    assert proof["verification_published_under_shared_flock"] is True
    actual = A.read(pair.RUN/"admission.json")
    assert proof["predecessors"] == actual["predecessors"] == owner.gate(bound)
    cross = actual["predecessors"]
    assert cross["cross_board_binding"] == A.pin(owner.BIND)
    assert cross["cross_result"]["path"] == bound["board_result"]
    assert cross["cross_pre_fiscal_flock"] == bound["cross_acquisition"]
    assert not A.process_identity(bound["fiscal_waiter"]["pid"]) and not A.process_identity(bound["fiscal_waiter"]["ppid"])
    active = set(owner.earlier.lock_openers())
    assert {bound["fiscal_waiter"]["pid"],bound["fiscal_waiter"]["ppid"],recovery_start["pid"]}.isdisjoint(active)
    phases = {}
    for phase in ("compute","check"):
        native = proof["native"][phase]
        launch, wait, identity = (A.read(A.checked(native[name])) for name in ("launch","wait","identity"))
        assert wait["exit_code"] == 0 and wait["source"] == "OWN_SUBPROCESS_WAIT"
        assert recovery_start["original_native_exits"][phase] == native["wait"]
        assert launch["pid"] == wait["pid"] == identity["pid"] == native["pid"]
        assert identity["ppid"] == native["ppid"] == bound["fiscal_waiter"]["pid"]
        assert (identity["inherited_lock_device"], identity["inherited_lock_inode"]) == (
            actual["lock_device"], actual["lock_inode"])
        assert A.process_identity(native["pid"]) is None and native["pid"] not in active
        phases[phase] = native
    assert phases["compute"]["pid"] != phases["check"]["pid"]
    assert datetime.fromisoformat(phases["compute"]["exited"]) <= datetime.fromisoformat(phases["check"]["started"])
    assert datetime.fromisoformat(phases["check"]["exited"]) <= datetime.fromisoformat(proof["at"])
    result = {"at":A.now(),"status":"PASS_FISCAL_REAL_NATIVE_AND_B_TERMINAL","scope":pair.SCOPE,
              "queue_exit":own_exit,"exit_code":0,"generation":"AUTHORIZED_CROSS_BOARD_OWNER",
              "original_queue_exit":A.pin(ORIGINAL_EXIT),"original_queue_exit_code":1,
              "recovered_readback":A.pin(RECOVERY),"readback_only_recovered_under_reacquired_flock":True,
              "production_lease_released_before_readback_recovery":True,
              "fiscal_waiter":bound["fiscal_waiter"],"fiscal_waiter_exited":True,
              "verification":A.pin(PROOF),"admission":A.pin(pair.RUN/"admission.json"),"native":phases,
              "verified_under_common_flock":True,"shared_lock_released":True,"shared_lock":proof["shared_lock"],
              "current_lock_openers":list(active),"cross_result":cross["cross_result"],
              "cross_board_binding":A.pin(owner.BIND),"cross_original_lock_release":cross["cross_original_lock_release"],
              "structure_keys":753462,"prespecified_samples":5832,"prespecified_differences":0,
              "verified_parquets":896,"formal_ledger_written":False}
    A.save(owner.SUCCESS,result)
    assert A.read(owner.SUCCESS)==result
    return result


def main():
    assert EXIT.is_file()
    bound = A.read(owner.BIND)
    exit_ref = A.pin(EXIT)
    code = int(EXIT.read_text())
    assert A.pin(HOME/"RESULT_AFTER_CROSS_RETRY.json") == bound["previous_fiscal_result"]
    assert not A.process_identity(bound["fiscal_waiter"]["pid"])
    success = publish_success(bound,exit_ref) if code == 0 else None
    current = pair.live()
    assert (current["official_months"],current["official_keys"]) == (96,36960300)
    file_names = ("BOARD_OWNER_WAIT_PLAN.json","CROSS_BOARD_OWNER_BINDING.json","DAILY6_BOARD_OWNER_HANDOFF.json","ACTUAL_BOARD_TO_FISCAL.json","DECEMBER_CHECKPOINT.json",
                  "follow_cross_board.py","finalize_cross_board.py","readback.py","run_pair.py","STAGING.json",
                  "queue_board_owner.log","queue_board_owner.exit","VERIFICATION.json","DAILY6_FISCAL_TERMINAL.json",
                  "recover_board_readback.py","queue_board_readback.exit","queue_board_readback.log",
                  "BOARD_READBACK_RECOVERY_STARTED.json","BOARD_READBACK_RECOVERY_VERIFIED.json",
                  "board-wait-attempt1/queue_board_owner.log","board-wait-attempt1/queue_board_owner.exit")
    delivered = [A.pin(HOME/name) for name in file_names if (HOME/name).is_file()]
    for name in ("admission.json","compute.log","compute.exit.json","compute.launch.json","compute.identity.json",
                 "check.log","check.exit.json","check.launch.json","check.identity.json","final_live_readback.json"):
        p = pair.RUN/name
        if p.is_file():
            delivered.append(A.pin(p))
    for ref in delivered:
        A.checked(ref)
    rel = (HOME/"follow_cross_board.py").relative_to(A.ROOT)
    record = {"status":"PASS" if success else ("BLOCKED" if code==75 else "ISSUES"),
              "scope":pair.SCOPE,"at":A.now(),"command":f'.venv-qlib/bin/python -B -u "{rel}" {A.pin(pair.STAGING)["sha256"]}',
              "actual_exit_code":code,"terminal":exit_ref,"original_outer_exit":A.pin(ORIGINAL_EXIT),
              "original_outer_exit_code":1,"recovered_stage":"readback_only",
              "readback_recovery_command":f'.venv-qlib/bin/python -B -u "{(HOME/"recover_board_readback.py").relative_to(A.ROOT)}"',
              "inputs":{"frozen_scope":A.pin(pair.STAGING),
              "approved_cross_owner":A.pin(owner.BIND),"old_cross_failure":bound["prior_cross_failed_check_result"],
              "prior_fiscal_blocked":bound["previous_fiscal_result"]},"deliverables":delivered,
              "verified_business_evidence":success,"daily6_success":A.pin(owner.SUCCESS) if success else None,
              "unchanged_official":current,"clickup_keys":["02:F03-03"],"clickup_task_id":"14znrcgtw53",
              "working_directory":str(A.ROOT),"old_scheduler_or_official_writes":0,"clickup_writes":0}
    A.save(REPORT,record)
    print(json.dumps(A.pin(REPORT),ensure_ascii=False))


if __name__ == "__main__":
    main()
