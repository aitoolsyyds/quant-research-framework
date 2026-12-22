"""Return Wave 10 readiness and later produce the B record from genuine native exits."""
from datetime import datetime
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

import recovery
from compatibility import publisher

HERE=Path(__file__).resolve().parent
LANES=HERE.parent.parent
PRIOR_W9=HERE.parent/"wave9"
PRIOR_W9_SHA="a62f68574fbc2ac27aa930a43aefc3495fa97a8a5db86022ffd0281e7b358ff3"


def bind_future_b(t):
    old=t["checked"]({"path":str(PRIOR_W9/"finish.py"),
                      "sha256":"0e0a40ddba562adbd7e2c0dd61b803017a5a235f366e110856996f0e9e84e9d7"})
    source=old.read_text()
    start=source.index("def evidence(t):")
    end=source.index("\n\ndef run_logs(t):")
    code=source[start:end]
    preflight_old='doc(HERE/"QUEUED.json")["recovery_node"]'
    preflight_now='doc(t["RUN"]/"SELECTION.json")["node"]'
    t["need"](code.count(preflight_old)==1,"Signed prior acceptance adapter binding changed")
    code=code.replace(preflight_old,preflight_now)
    ns={"HERE":HERE,"publisher":publisher}
    exec(compile(code,str(old),"exec"),ns)
    return ns["evidence"]


def future_b_record(t):
    adapter=bind_future_b(t)
    t["need"]((t["RUN"]/"VERIFIED.json").is_file(),"Exact native production and frozen B must pass before generating a record")
    return adapter(t)[1]


def predecessor(t):
    d=t["doc"]
    tech=LANES/"technical/wave7"
    daily=LANES/"daily6/wave3"
    cross=LANES/"cross26/wave2"
    daily_board=d(daily/"BOARD_REGISTRATION.json")
    board_plan=d(t["checked"](daily_board["original_board_plan_exit"]))
    original_daily=t["ROOT"]/"因子研究与量化选股/V1.2全量验收/daily6_wave3_50_2023_run_002/native/scheduler.exit.json"
    actual_daily=d(original_daily) if original_daily.exists() else None
    tech_log=tech/"TRIALS.jsonl"
    tech_rows=[]
    if tech_log.exists():
        tech_rows=[json.loads(line) for line in tech_log.read_bytes().splitlines()]
    tech_acq=[row for row in tech_rows if row.get("event")=="LOCK_ACQUIRED"]
    tech_release=[row for row in tech_rows if row.get("event")=="LEAVING_LOCK_CONTEXT"]
    cross_in=d(cross/"QUEUE_ADMISSION_2016_B00.json")
    live=recovery.observe_shared_lock()
    t["need"](daily_board["scope"]=="other39-daily6.50.2023"
         and daily_board["original_path_validation_changed"] is False
         and (board_plan.get("native_exit",board_plan.get("exit_code")))==0
         and cross_in["task"]=="cross26.00.2016", "Named predecessor evidence changed")
    return {
        "shared_lock_observation":live,"attempted_by_this_lane":False,
        "all_three_have_priority_over_this_monthly_year":True,
        "technical_wave7":{"queued":t["pin"](tech/"QUEUE.json"),
                           "native_trace_observed":t["pin"](tech_log) if tech_log.exists() else None,
                           "observed_acquisition":tech_acq[-1] if tech_acq else None,
                           "observed_release_marker":tech_release[-1] if tech_release else None},
        "daily_50_2023":{"original_BOARD":t["pin"](daily/"BOARD_REGISTRATION.json"),
                          "original_BOARD_plan_native_exit":board_plan.get("native_exit",board_plan.get("exit_code")),
                          "native_scheduler_exit":t["pin"](original_daily) if actual_daily else None,
                          "native_scheduler_exit_code":actual_daily["native_exit"] if actual_daily else None},
        "cross26_00_2016":{"admission":t["pin"](cross/"QUEUE_ADMISSION_2016_B00.json"),
                             "isolated_queue":t["pin"](cross/"cross26.00.2016/QUEUE.json"),
                             "admission_tail_ready":cross_in["status"],
                             "heavy_lock_taken_at_admission":cross_in["heavy_lock_acquired"]},
        "next_acquisition_condition":"Verify all three predecessor slots have been run or handed back by the controller, then recheck year ownership and use the same lock.",
    }


def command(t,file,args):
    return f'.venv-qlib/bin/python -B "{HERE.relative_to(t["ROOT"])}/{file}" {args}'


def readiness(t):
    d,pin,checked,need,save=(t[k] for k in ("doc","pin","checked","need","save"))
    row,live,owner=t["identify"]()
    scope=t["SCOPE"]
    prep=d(t["READSET"])
    ranked=d(HERE/"EARLIEST_YEAR_AUDIT.json")
    existing=d(HERE/"EXISTING_PRODUCTION_AUDIT.json")
    selection=d(t["RUN"]/"SELECTION.json")
    node=d(t["NODE"])
    b=prep["frozen_B_states"]
    need(ranked["chosen"]["scope"]==scope and ranked["chosen"]["full_keys"]==b["full_keys"]==row["keys"]
         and b["sample_keys"]==row["source_expectation_keys"]==1464
         and b["full_key_sha256"]==row["full_key_sha256"]
         and b["sample_keys_sha256"]==row["source_expectation_keys_sha256"]
         and len(prep["expected_parts"])==18 and len(prep["prepared_frames"])==552
         and sum(r["keys"] for r in prep["expected_parts"].values())==32086
         and node["identity"]==t["digest"](node["isolated_binding"])
         and node["isolated_binding"]["year_readset"]==pin(t["READSET"])
         and selection["existing_complete_or_partial_blocks"]==0
         and selection["shared_lock_observed"]["acquisition_attempted"] is False
         and not t["OUT"].exists() and not t["STATE"].exists(),
         "Frozen next scope or isolated execution ownership differs")
    for ref in prep["prepared_payloads"]+prep["public_references"]+prep["B_payloads"]:
        checked(ref)
    for name in ("preflight.exit","existing_scan.exit","ranking.exit","already_computed_43_2013.exit"):
        need((HERE/name).read_text().strip()=="0",f"Preparatory command failed: {name}")
    owners=[r["scope"] for r in existing["read_only_adoption_candidates"]]
    need(set(owners)<={"month61.43.2013"},"New archived complete candidate requires coordination")
    already=d(HERE/"ALREADY_COMPUTED_43_2013.json")
    source=d(checked({"path":str(PRIOR_W9/"RESULT.json"),"sha256":PRIOR_W9_SHA}))
    need(already==d(checked(source["B_43_2013"]["record"])) and already["scope"]=="month61.43.2013"
         and already["formal_keys"]==22997,"Wave 9 pending genuine B record does not reproduce")
    before=predecessor(t)
    queue=HERE/"PREDECESSOR_OBSERVATION.json"
    save(queue,before)
    phases=[
        {"name":"production","phase":"compute","planned_native_folder":str(t["ATTEMPTS"]/"compute-001"),
         "planned_output":str(t["OUT"]/"producer_attempts/001/RESULT_READY.json"),"expected_shards":18,
         "whole_scope_keys":32086,"resource":node["work_resource"]},
        {"name":"independent_B","phase":"check","planned_native_folder":str(t["ATTEMPTS"]/"check-001"),
         "planned_output":str(t["ATTEMPTS"]/"check-001/receipt.json"),"frozen_B_samples":1464,
         "expected_states":b["states"],"tolerance":{"abs":1e-12,"rel":1e-10},"resource":node["check_resource"]},
    ]
    return {
        "status":"PASS","scope":scope,"clickup_task_keys":["02:F03-03"],
        "operational_state":"PREFLIGHT_COMPLETE_WAITING_AFTER_NAMED_PREDECESSORS_NO_NATIVE_RUN",
        "as_of":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "formal_at_observation":{"bucket_years":live["axis"]["accepted_bucket_years"],"keys":live["axis"]["accepted_keys"]},
        "earliest_scope_audit":pin(HERE/"EARLIEST_YEAR_AUDIT.json"),"live_ownership_readback":owner,
        "year_readset":pin(t["READSET"]),"exact_isolated_node":pin(t["NODE"]),"ready_only_preflight":pin(t["RUN"]/"SELECTION.json"),
        "planned":{
            "retained_shards_reused":0,"original_source_scope":"A97 prepared cache and frozen same-year B oracle only",
            "eligible_securities":len(prep["native_date_caps"]),"prepared_shards":len(prep["prepared_payloads"]),
            "prepared_row_groups":len(prep["prepared_frames"]),
            "prepared_file_bytes":sum(r["bytes"] for r in prep["prepared_payloads"]),
            "annual_encoded_plus_decoded_bound_bytes":prep["exact_annual_row"]["base_encoded_plus_decoded_upper_bytes"],
            "B_checkpoint_file_bytes":sum(r["bytes"] for r in prep["B_payloads"]),
            "wall_seconds_budget_per_phase_across_attempts":node["task"]["timeout_seconds"],
            "full_key_sha256":b["full_key_sha256"],"B_sample_key_sha256":b["sample_keys_sha256"],
            "phases":phases,"hash_and_receipt_readback":str(t["RUN"]/"VERIFIED.json"),
        },
        "reusable_prior_results":{"scan":pin(HERE/"EXISTING_PRODUCTION_AUDIT.json"),"partial_scopes":len(existing["other_retained_partial_controls"]),
             "new_complete_candidate_for_this_lane":False,"existing_43_2013_owned_by_controller":pin(HERE/"ALREADY_COMPUTED_43_2013.json"),
             "existing_43_2013_official_now":"month61.43.2013" in live["accepted_scopes"]},
        "predecessor_observation":pin(queue),"recovery":pin(HERE/"recovery.py"),"isolated_entry":pin(HERE/"next_entry.py"),
        "commands":{"executed_preflight":command(t,"recovery.py","preflight"),"preflight_exit":pin(HERE/"preflight.exit"),
                    "once_predecessors_have_passed":command(t,"recovery.py","run 0"),
                    "after_native_completion":command(t,"recovery.py","verify"),
                    "B_compatible_record_after_native_completion":command(t,"finish.py","record")},
        "boundary":{"native_compute_started":False,"native_B_check_started":False,"old_scheduler_signaled":False,
                    "formal_write":False,"shared_heavy_lock_attempted":False,"clickup_write":False},
    }


if __name__=="__main__":
    mode,=sys.argv[1:]
    t=recovery.adapter()
    if mode=="record":
        print(json.dumps(future_b_record(t),ensure_ascii=False,indent=2))
    else:
        t["need"](mode=="prepare-result","Use prepare-result or record")
        p=HERE/"RESULT.json"
        t["save"](p,readiness(t))
        print(json.dumps(t["pin"](p),ensure_ascii=False))
