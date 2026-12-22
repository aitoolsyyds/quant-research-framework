"""Independently read back the pinned release, native test exits and real audit."""
import json
from pathlib import Path
from pair_parent import HERE, PY, RELEASE, checked, pin, read, need, now, seal

IDS={"month":"synthetic-month-33-2012","daily":"synthetic-daily-51-2023"}


def entry_run(case, summary):
    path=checked(summary["result"])
    proof=read(path)
    native=proof["process_waited"]
    expected="PASS_PAIR" if case=="success" else ("BLOCKED_BEFORE_PAIR" if case.startswith("prepare") or case=="external_busy"
                                                  else "ISSUES_ONE_OR_BOTH_LANES_FAILED")
    need(proof["status"]==expected and not proof["production_mode"] and
         not proof["lease"]["explicit_unlock_called"],"SYNTHETIC_RESULT_CHANGED "+case)
    result={"controller_exit":summary["exit"],"report":summary["result"]}
    if case=="external_busy":
        need(proof["lease"]["controller"]["actual_acquisition"] is None,"BUSY_OPENED_LEASE")
        return result
    lock=proof["lease"]
    need(lock["preclose_drain"]["all_other_openers_gone"] and lock["controller"]["controller_fd_closed"],
         "LEASE_NOT_DRAINED")
    claim=read(checked(lock["controller"]["actual_acquisition"]))
    prep=native["daily_prepare"]
    need(prep==read(path.parent/"daily_prepare.exit.json") and prep["source"]=="OWN_SUBPROCESS_WAIT",
         "DAILY_PREPARE_WAIT_MISSING")
    p=read(checked(prep["launch"]))
    need(p["inherited_fd"]==claim["fd"] and p["pid"]==prep["pid"] and p["process_identity"],"PREPARE_PROCESS_BINDING")
    result["prepare_process_exit"]=prep["native_exit"]
    result["prepare_interruption"]=prep["interruption"]
    if case.startswith("prepare"):
        need(not (path.parent/"month.launch.json").exists() and not (path.parent/"daily.launch.json").exists(),
             "PREPARATION_FAILURE_LAUNCHED_WORKER")
        return result
    traces={}
    for role in IDS:
        leaf=summary["adapters_observed_together"][role]
        launched=native["lanes"][role]
        own=read(checked(launched["launch"]))
        native_path=path.parent.parent/role/"state/attempts"/IDS[role]/"compute-001/exit.json"
        work=read(native_path)
        need(launched==read(path.parent/f"{role}.exit.json") and launched["source"]=="OWN_SUBPROCESS_WAIT"
             and own["inherited_fd"]==claim["fd"]==leaf["descriptors"]["production"]
             and own["at"]>=prep["at"] and work["adapter_pid"]==leaf["pid"],
             "SHARED_DESCRIPTOR_OR_PROCESS_PROOF_CHANGED "+case+" "+role)
        traces[role]={"launcher_exit":launched["native_exit"],"native_compute_exit":work["native_exit"],
                      "timeout":launched["interruption"],"launcher":launched["launch"],"native_compute":pin(native_path)}
    for role,b in native["successful_business_receipts"].items():
        for ref in b["phases"].values():
            status=read(checked(ref))
            need(status["native_exit"]==status["supervisor_exit"]==0,"SUCCESSFUL_PEER_NATIVE_CHANGED")
        r=read(checked(b["receipt"]))
        need(r["complete"] and r["status"]=="passed" and r["task_identity"]==b["identity"],"SUCCESSFUL_PEER_B_CHANGED")
    result["outcomes"]=traces
    result["successful_native_B"]=sorted(native["successful_business_receipts"])
    if case.startswith("month_") or case.startswith("daily_"):
        failed=case.split("_")[0]
        other="daily" if failed=="month" else "month"
        need(result["successful_native_B"]==[other] and native["lanes"][other]["at"]>=native["lanes"][failed]["at"],
             "SUCCESSFUL_PEER_DID_NOT_SETTLE_INDEPENDENTLY")
        if case.endswith("_failure"):
            need(traces[failed]["native_compute_exit"]==13,"FIXTURE_NATIVE_FAILURE_DRIFT")
        else:
            need(traces[failed]["timeout"]=="LANE_TIMEOUT" and traces[other]["timeout"] is None,
                 "FIXTURE_TIMEOUT_AFFECTED_SIBLING")
    if case=="success":
        need(summary["duplicate_proof"]["exit"]==summary["duplicate_proof"]["terminal_repeat_exit"]==73,
             "DUPLICATE_DID_NOT_REFUSE_ACTIVE_AND_TERMINAL")
    return result


def main():
    release=read(RELEASE)
    for item in release["source"].values():
        checked(item)
    report=read(HERE/"SYNTHETIC_ACCEPTANCE_FINAL.json")
    audit=read(HERE/"AUDIT_REAL_INTERFACES.json")
    need(audit["status"]=="VERIFIED_CONTROLLER_INTERFACES_NO_SLOT_CLAIMED"
         and not audit["real_lock_stat_or_opened"] and not audit["production_launched"]
         and audit["release"]==pin(RELEASE) and report["status"]=="PASS"
         and audit["daily_final_config_exists"] is False
         and report["daily_result_protocol"]["changed_fd_rejected"],"REAL_GATE_OR_SYNTHETIC_STATUS_CHANGED")
    for ref in audit["predecessors"].values():
        checked(ref)
    cases={name:entry_run(name,e) for name,e in report["cases"].items()}
    need(len(cases)==8,"EXPECTED_EIGHT_SYNTHETIC_SCENARIOS")
    commands={}
    for tag,argv in (
        ("build-final",[str(PY),"-B",str(HERE/"build_release.py")]),
        ("test-final",[str(PY),"-B",str(HERE/"rehearse.py")]),
        ("audit",[str(PY),"-I","-B",str(HERE/"pair_parent.py"),"audit","--release-sha256",pin(RELEASE)["sha256"]]),
    ):
        exit_file=HERE/f"{tag}.exit"
        need(exit_file.read_text().strip()=="0","SHELL_VERIFICATION_NONZERO "+tag)
        commands[tag]={"argv":argv,"exit_code":0,"exit_file":pin(exit_file),"stderr":pin(HERE/f"{tag}.stderr")}
        commands[tag]["stdout"]=pin(HERE/("AUDIT_REAL_INTERFACES.json" if tag=="audit" else f"{tag}.stdout"))
    product={
        "status":"PASS",
        "scope_of_pass":"Real controller entry implemented and inspected read-only. Orchestration tested solely with installed native synthetic tasks.",
        "at":now(),"parent_entry":release["source"]["parent"],"monthly_worker":release["source"]["month_worker"],
        "release":pin(RELEASE),"real_interop_sources":release["source"],"docs":pin(HERE/"中控启动与退出.md"),
        "synthetic_evidence":pin(HERE/"SYNTHETIC_ACCEPTANCE_FINAL.json"),"native_test_outcomes":cases,
        "real_interface_audit":pin(HERE/"AUDIT_REAL_INTERFACES.json"),"actual_command_and_exits":commands,
        "real_boundary":{"authority_issued":False,"real_shared_lock_touched":False,"real_compute_started":False,
                         "real_prep_started":False,"formal_ledger_written":False,"clickup_changed":False,
                         "production_version_changed":False},
        "remaining":["Central controller publishes a genuine time-bounded slot + digest for the waiting process.",
                     "Completed technical and Cross26 receipts read back; Daily52 final board configuration remains awaiting the real authorized prepare.",
                     "Real dual production, peak resource use, and formal acceptance remain to be verified."],
        "clickup_task_keys":["02:F03-03"],
    }
    print(json.dumps(seal(HERE/"RESULT.json",product),ensure_ascii=False))


if __name__=="__main__":
    main()
