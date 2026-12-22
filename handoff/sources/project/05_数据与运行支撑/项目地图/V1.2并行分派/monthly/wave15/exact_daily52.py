"""Replay the actual Board 52/2023 control registration through the installed scheduler."""
from pathlib import Path

from preview import (HERE, LANES, MONTHLY, FACTORS, FROZEN, LOCK, D51, D52, PY, checked, daily52_controls,
                     pin, read, require, seal, subprocess_receipt, observe_resources, snapshot_formal)


def main():
    source=LANES/"daily6/wave7/BOARD_CONTROL_REGISTRATION.json"
    body=read(source)
    original=body["proof"]
    require(not body["production_ready"] and original["state"]=="ORIGINAL_CONTROL_PLAN_PASSED"
            and original["isolated"] is False and body["frozen"]["task"]==D52,"NOT_EXACT_DAILY52_BOARD")
    owner=Path(original["owner"])
    require(owner==FACTORS/"V1.2全量验收/daily6_wave7_52_2023_run_001","BOARD_OWNER_PATH_CHANGED")
    config,policy=(checked(original[k]) for k in ("config","exact_policy"))
    entry=checked(original["entry"])
    require(config.parent==policy.parent==entry.parent==owner,"BOARD_CONTROL_PATH_CHANGED")
    current=read(config)
    task,=current["tasks"]
    roots={Path(p["path"]).parent for p in task["inputs"]}
    labels={Path(p["path"]).name for p in task["inputs"]}
    prep=FROZEN/D52/"execution_v1"
    require(roots=={prep,prep.parent} and labels=={
        "READY.json","PROJECTION_SCOPE.json","PRESPECIFIED_SCOPE.json","PLAN.json","SAMPLES.json","TARGETS.json"
    },"DAILY52_INPUT_SCOPE_NOT_CONTROL_ONLY")
    frozen=daily52_controls()
    require(task["id"]==D52 and task["resume_policy"]=="fresh_only" and task["max_attempts"]==1
            and task["timeout_seconds"]==7200,
            "DAILY52_REAL_TEMPLATE_RECOVERY_POLICY_CHANGED")
    final_names=("config.json","EXPECTED_READY.json","ORACLE_ROOT_ACCEPTANCE.json","REQUEST.json",
                 "RELEASE.json","ADOPTION.json","oracle","state","outputs")
    before={name:(owner/name).exists() for name in final_names}
    original_exit=read(checked(original["dry_runs"]["exact_registry"]["exit"]))
    original_plan=read(checked(original["dry_runs"]["exact_registry"]["log"]))
    require(original_exit["native_exit"]==0 and original_plan==original["dry_runs"]["exact_registry"]["body"],
            "ORIGINAL_BOARD_NATIVE_EXIT_NOT_BOUND")
    formal=snapshot_formal()
    require(formal["first_unbooked_daily_queue_scope"]==D52 and formal["daily51_finalized_formally"],
            "DAILY_51_FORMAL_HANDOFF_NOT_COMPLETE")
    install=read(MONTHLY/"wave14/RESULT.json")
    executable=checked(install["sole_candidate_entry"]).parent/"scheduler_v2/pipeline.py"
    expected=read(checked(install["installed_manifest"]))["files"]["scheduler_v2/pipeline.py"]
    require(pin(executable)["sha256"]==expected["sha256"],"INSTALLED_PIPELINE_CHANGED")
    receipt,plan=subprocess_receipt("daily_52_exact_board_plan",
                                   [str(PY),"-B",str(executable),"--config",str(config),"--policy",str(policy),"plan"],0)
    require(plan==original_plan and plan["dry_run"] and plan["tasks"][0]["id"]==D52,
            "INSTALLED_CANDIDATE_REAL_CONTROL_IDENTITY_CHANGED")
    require(before=={name:(owner/name).exists() for name in final_names},"DAILY52_BOARD_STATE_CHANGED_DURING_DRY_RUN")
    require(snapshot_formal()==formal,"FORMAL_STATE_CHANGED_DURING_EXACT_PLAN")
    observation=observe_resources()
    seal(HERE/"RESOURCE_EXACT_RECHECK.json",observation)

    # The original technical wrapper admits its 51 predecessor from these pinned finished controls.
    previous=read(LANES/"daily6/wave6/RESULT.json")
    admission=read(checked(previous["admission"]))
    earlier=admission["earlier"]
    st=LOCK.stat()
    require(previous["scope_id"]==D51 and earlier["ready"] and all(
        earlier[k]["ready"] for k in ("technical","cross26","fiscal","monthly"))
        and (admission["device"],admission["inode"])==(st.st_dev,st.st_ino),
        "TECHNICAL_51_ADMISSION_EVIDENCE_NOT_MATCHING")
    seal(HERE/"DAILY52_EXACT_BOARD_READBACK.json",{
          "status":"EXACT_BOARD_CONTROL_NATIVE_PLAN_MATCHED_FINAL_PRODUCTION_PLAN_ABSENT" if not before["config.json"] else
          "EXACT_BOARD_CONTROL_REPLAY_MATCHED_LATEST_FINAL_PRODUCTION_PLAN_NOT_VALIDATED",
          "registration":pin(source),"actual_board_owner":str(owner),"native":receipt,
          "exact_control_scheduler_identity":plan["tasks"][0]["identity"],"native_control":plan,
          "original_scheduler_exit":original["dry_runs"]["exact_registry"]["exit"],
          "original_registry_rejection_exit":original["dry_runs"]["legacy_registry"]["exit"],
          "final_control_presence":before,"frozen":frozen,"formal":formal,
          "recovery_policy":{"mode":task["resume_policy"],"attempts":task["max_attempts"],
                             "per_phase_timeout_seconds":task["timeout_seconds"],
                             "checkpoint_resume_bound":False},
          "technical_next":{"daily51_predecessor_scope":D51,"pinned_daily51_admission":previous["admission"],
                            "prior_daily51_native_owner_no_longer_seen_on_shared_lock":
                                admission["pid"] not in observation["lock"]["openers"],
                            "cross_fiscal_daily51_evidence_matches":True,
                            "scope":"tech265.03.2010.SHARADAR:192451","production_gate_invoked":False},
          "candidate_production_started":False,"formal_write":False,"production_lock_acquisition_attempted":False,
          "market_payload_body_reads":0,"fresh_resource":pin(HERE/"RESOURCE_EXACT_RECHECK.json")})


if __name__=="__main__":
    main()
