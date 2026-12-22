"""Read back Wave 16 evidence and write the preflight-only handoff."""
from pathlib import Path
import json

from pair_config import HERE, CROSS, PY, pin, checked, read, require, save, now, preflight_process, terminal_signals


def command(tag, script):
    outcome=HERE/f"{tag}.exit"
    require(outcome.read_text().strip()=="0","NONZERO_LOCAL_PROCESS "+tag)
    return {"argv":[str(PY),"-B",str(HERE/script)],"exit_code":0,"exit_file":pin(outcome),
            "stdout":pin(HERE/f"{tag}.stdout"),"stderr":pin(HERE/f"{tag}.stderr")}


def main():
    month=read(HERE/"MONTHLY_CONTROL.json")
    c=read(HERE/"PAIR_CONFIGURATION.json")
    f=read(HERE/"SYNTHETIC_PAIR_FAILURE.json")
    requested=c["frozen_pair"]
    m,d=(f["scenarios"][s] for s in ("month","daily"))
    require(month["scope"]=="month61.33.2013" and month["structure_keys"]==31598 and month["B_fixed_count"]==1464,
            "MONTHLY_FREEZE_READBACK_DRIFT")
    readset=read(checked(month["year_readset"]))
    native=read(checked(month["node"]))
    require(readset["scope"]==native["task"]["id"]==month["scope"] and not Path(month["planned_state"]).exists()
            and not Path(month["planned_output"]).exists(),"NATIVE_OWNER_STATE_CHANGED")
    require(c["production_activation_allowed"] is False and c["status"]=="PREPARED_CONTROLS_HOLD_BEFORE_REAL_PRODUCTION",
            "UNAUTHORIZED_RUN_INTENT")
    for case,phase in ((requested["monthly"]["projection_dry_run"],"month61.33.2013"),
                       (requested["daily"]["exact_native_plan"],"other39-daily6.52.2023")):
        receipt=read(checked(case["native"]))
        require(receipt["native_exit"]==0 and not receipt["inherited_lock_used"] and
                read(checked(receipt["stdout"]))==case["body"] and case["body"]["dry_run"]
                and case["body"]["tasks"][0]["id"]==phase,"NATIVE_DRY_RUN_EVIDENCE_CHANGED")
    for pin_entry in f["archived_evidence"].values():
        checked(pin_entry)
    require(len(f["archived_evidence"])==26 and all(s["sibling"]["unchanged"] for s in (m,d)) and m["exit"]==0
            and [s["mode"] for s in m["recovery_native"]]==["checkpoint","checkpoint"]
            and d["fresh_only_after_resume"]["compute_attempts"]==1
            and d["fresh_only_after_resume"]["check_attempts"]==0,"FAILURE_AND_SIBLING_EVIDENCE_CHANGED")
    current=terminal_signals(preflight_process())
    draft=CROSS/"COORDINATOR_SLOT_DRAFT.json"
    if draft.is_file():
        current["cross26_032_040"]["current_draft"]={"ref":pin(draft),"status":read(draft)["status"]}
    day_path=Path(requested["daily"]["board"])
    current["daily_final_file_existence"]={name:(day_path/name).exists() for name in requested["daily"]["final_controls_present"]}
    gate=save("LATEST_GATES.json",current|{"at":now()})
    logs={tag:command(tag,name) for tag,name in (("monthly-prep","prepare_month.py"),("pair-config","pair_config.py"),
                                                  ("sandbox","failure_sandbox.py"))}
    history=HERE/"monthly-prep-first.exit"
    require(history.read_text().strip()=="1","INITIAL_ADAPTER_ERROR_NOT_RETAINED")
    files=["MONTHLY_CONTROL.json","MONTHLY_PRIORITY.json","PAIR_CONFIGURATION.json","RESOURCE_OBSERVATION.json",
           "LATEST_GATES.json","SYNTHETIC_PAIR_FAILURE.json","并行准入与恢复.md","prepare_month.py","pair_config.py",
           "failure_sandbox.py","seal_result.py"]
    return save("RESULT.json",{
        "status":"PASS","scope":"month61.33.2013 + other39-daily6.52.2023","at":now(),
        "scope_of_pass":"Candidate monthly freeze and original daily control were checked read-only. Installed native plans and isolated branch failures were exercised.",
        "real_parallel_production_readiness":"BLOCKED",
        "deliverables":{name:pin(HERE/name) for name in files},
        "native_config_previews":{"month":requested["monthly"]["projection_dry_run"]["native"],
                                   "day_exact_BOARD":requested["daily"]["exact_native_plan"]["native"]},
        "native_recovery_tests":{
             "monthly":{"first_native_exit":m["failed_initial_native_exit"]["native_exit"],"recovery_exit":m["exit"],
                        "checkpoint_reused":True,"other_lane_pass_preserved":True},
             "daily":{"first_native_exit":d["failed_initial_native_exit"]["native_exit"],"resume_exit":d["exit"],
                      "additional_native_attempts":0,"other_lane_pass_preserved":True}},
        "sources":{"monthly_next_node":month["node"],"year_readset":month["year_readset"],
                   "daily_board_control":requested["daily"]["registration"],"runtime":c["installed_version"]},
        "latest_predecessor_readback":gate,
        "command_evidence":logs,
        "first_preparation_attempt":{"exit":pin(history),"stderr":pin(HERE/"monthly-prep-first.stderr"),
                                     "reason":"Metadata save helper was imported from its original owner before successful retry."},
        "remaining":[
            "Technical 192451 native check and release, then Cross032-040 authorized slot, native check and release.",
            "Real final Board52 oracle and configuration plus signed production identity and original fresh-only recovery boundary.",
            "Controller authorization for the dual slot, versioned entry bindings, exact per-year body readback and live resource admission.",
        ],
        "boundary":{"production_started":False,"production_shared_lock_touched":False,"production_version_switched":False,
                    "production_market_or_B_body_opened":False,"formal_ledger_writes":0,"ClickUp_writes":0,"API_used":False},
        "clickup_task_keys":["02:F03-03"],
    })


if __name__=="__main__":
    print(json.dumps(main(),ensure_ascii=False))
