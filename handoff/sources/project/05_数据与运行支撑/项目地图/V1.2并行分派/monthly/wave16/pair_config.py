"""Read current prerequisites and seal a non-activating dual-worker release contract."""
from datetime import datetime
from pathlib import Path
import json
import os
import re
import shutil
import subprocess
import sys
import time
from zoneinfo import ZoneInfo

HERE=Path(__file__).resolve().parent
MONTHLY=HERE.parent
LANES=MONTHLY.parent
ROOT=LANES.parents[2]
FACTOR=ROOT/"因子研究与量化选股"
PY=ROOT/".venv-qlib/bin/python"
TECH=LANES/"technical/wave8"
CROSS=LANES/"cross26/wave6"
DAILY=LANES/"daily6/wave7"
MONTH="month61.33.2013"
DAY="other39-daily6.52.2023"
GIB=1<<30
sys.path.insert(0,str(MONTHLY/"wave15"))
from preview import checked, pin, read, require


def now():
    return datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()


def save(name,value):
    p=HERE/name
    with p.open("x") as f:
        json.dump(value,f,ensure_ascii=False,indent=2)
        f.write("\n")
    return pin(p)


def readback(argv):
    result=subprocess.run(argv,capture_output=True,text=True,timeout=12)
    return {"argv":argv,"exit":result.returncode,"stdout":result.stdout,"stderr":result.stderr}


def preflight_process():
    watched=["technical/wave8/","cross26/wave6/","cross26_wave5_2016_00_offsets032_040_run_001",
             "daily6_wave7_52_2023_run_001","month61.33.2013"]
    observations=[]
    raw=readback(["ps","-ww","-axo","pid=,ppid=,pgid=,stat=,rss=,pcpu=,command="])
    require(raw["exit"]==0,"PS_OBSERVATION_FAILED")
    for line in raw["stdout"].splitlines():
        fields=line.strip().split(maxsplit=6)
        if len(fields)==7 and "python" in Path(fields[-1].split()[0]).name.lower() and any(t in fields[-1] for t in watched):
            pid,ppid,pgid,state,rss,cpu,command=fields
            observations.append({"pid":int(pid),"parent":int(ppid),"pgid":int(pgid),"state":state,"rss_KiB":int(rss),
                                 "cpu_percent":float(cpu),"argv":command})
    return observations


def terminal_signals(processes):
    cross=read(CROSS/"RESULT.json")
    require(cross["scope"]=="cross26.00.2016.segment.032_040","CROSS_SCOPE_CHANGED")
    def trace(path):
        if not path.is_file():
            return []
        raw=path.read_bytes()
        # A live owner may have begun appending another row.
        end=raw.rfind(b"\n")+1
        return [json.loads(line) for line in raw[:end].splitlines()]
    logs=trace(TECH/"TRIALS.jsonl")
    tech_released=[row for row in logs if row.get("event")=="LEAVING_LOCK_CONTEXT"]
    files={name:pin(TECH/name) for name in ("EXECUTION_LAUNCH.json","EXECUTION_LIVE_NATIVE_LOCK.json",
             "EXECUTION_RESULT.json","TECHNICAL_EXECUTION_RESULT.json","EXECUTION_SUPERVISOR.exit") if (TECH/name).is_file()}
    path=Path(cross["slot_contract"]["file"])
    cross_gate={k:cross["slot_contract"][k] for k in ("ordered_predecessors","per_predecessor_disposition")}
    cross_gate.update(slot_present=path.is_file(),slot=str(path),readback=pin(CROSS/"RESULT.json"),
                      expected_keys=cross["expected_keys"],fixed_state_samples=cross["fixed_state_samples"])
    return {"technical_192451":{"files":files,"events":[{k:r[k] for k in ("at","event","native","task","pid") if k in r}
                  for r in logs],"release_markers":len(tech_released),
                  "observed_live_processes":[r for r in processes if "technical/wave8/" in r["argv"]]},
            "cross26_032_040":cross_gate,"real_lock_open_attempted":False,"real_lock_stat_or_lsof_attempted":False}


def run_plan(runtime, config, policy, name):
    argv=[str(PY),"-B",str(runtime),"--config",str(config),"--policy",str(policy),"plan"]
    started=now()
    clock=time.monotonic()
    process=subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,stdin=subprocess.DEVNULL,text=True)
    out,err=process.communicate(timeout=40)
    for suffix,data in (("stdout",out),("stderr",err)):
        with (HERE/f"{name}.{suffix}").open("x") as stream:
            stream.write(data)
    receipt=save(f"{name}.exit.json",{"argv":argv,"pid":process.pid,"native_exit":process.returncode,"at":started,
                                    "wall_seconds":time.monotonic()-clock,"stdout":pin(HERE/f"{name}.stdout"),
                                    "stderr":pin(HERE/f"{name}.stderr"),"inherited_lock_used":False})
    require(process.returncode==0,out or err)
    body=json.loads(out)
    require(body["dry_run"] and len(body["tasks"])==1,"INVALID_NATIVE_PLAN_REPLAY")
    return {"native":receipt,"body":body}


def project_monthly_plan(runtime,monthly):
    src=read(checked(monthly["node"]))
    root=HERE/"inert_monthly_plan"
    root.mkdir()
    stop=root/"deny_child.py"
    stop.write_text("raise SystemExit(78)\n")
    header={"schema_version":1,"stage":"calculation_correctness_only","efficacy_authorized":False}
    target=root/"products"/"unwritten"
    state=root/"state"
    task=src["task"] | {"cwd":str(root),"outputs":[str(target)],
                         "inputs":[monthly["node"],monthly["year_readset"],pin(HERE/"MONTHLY_CONTROL.json")]}
    prefix=[str(PY),"-B","-u",str(stop)]
    classes={task["resource_class"]:src["work_resource"],task["check_resource_class"]:src["check_resource"]}
    rails=[]
    for phase,key,cls in (("compute","command","work_resource"),("check","check_command","check_resource")):
        task[key]=[*prefix,phase,str(target)]
        limits={k:v for k,v in src[cls].items() if k!="lane"} | {"timeout_seconds":task["timeout_seconds"]}
        rails.append({"role":phase,"cwd":str(root),"argv_prefix":prefix,"pins":[pin(PY),pin(stop)],
                      "checkpoint_safe":phase=="compute","tail_regex":[phase,re.escape(str(target))],
                      "limits":limits,"output_schema":"declared_outputs_v1" if phase=="compute" else "validator_receipt_v1"})
    config=root/"config.json"
    policy=root/"policy.json"
    shape={"production_slots":1,"comparison_slots":1,"memory_budget_bytes":2*GIB,
           "min_free_disk_bytes":8*GIB,"classes":classes}
    for path,value in ((config,header|{"scope":{"scope_id":MONTH,"control_only":True},"resource_limits":shape,"tasks":[task]}),
                       (policy,header|{"state_dir":str(state),"output_roots":[str(target.parent)],"entries":rails})):
        with path.open("x") as stream:
            json.dump(value,stream,ensure_ascii=False,indent=2)
    run=run_plan(runtime,config,policy,"monthly33_2013_preview")
    require(run["body"]["tasks"][0]["id"]==MONTH and run["body"]["tasks"][0]["resume_policy"]=="checkpoint"
            and not state.exists() and not target.parent.exists(),"MONTHLY_INERT_PLAN_SIDE_EFFECT")
    return run | {"projection_only":True,"config":pin(config),"policy":pin(policy)}


def main():
    pkg=read(MONTHLY/"wave14/RESULT.json")
    entry=checked(pkg["sole_candidate_entry"])
    manifest=read(checked(pkg["installed_manifest"]))
    runtime=entry.parent/"scheduler_v2/pipeline.py"
    require(manifest["files"]["scheduler_v2/pipeline.py"]["sha256"]==pin(runtime)["sha256"],
            "INSTALLED_RUNTIME_SHA_CHANGED")
    monthly=read(HERE/"MONTHLY_CONTROL.json")
    dayfile=DAILY/"BOARD_CONTROL_REGISTRATION.json"
    day=read(dayfile)
    original=day["proof"]
    board=Path(original["owner"])
    require(board==FACTOR/"V1.2全量验收/daily6_wave7_52_2023_run_001" and day["frozen"]["task"]==DAY
            and day["formal"]["state"]=="FORMAL_CONTINUATION_READY","ACTUAL_BOARD_CONTROL_NOT_ADMISSIBLE")
    dayconf,policy=(checked(original[k]) for k in ("config","exact_policy"))
    day_task,=read(dayconf)["tasks"]
    input_names={Path(r["path"]).name for r in day_task["inputs"]}
    require(input_names=={"READY.json","PROJECTION_SCOPE.json","PRESPECIFIED_SCOPE.json","PLAN.json","SAMPLES.json","TARGETS.json"}
            and all((FACTOR/"Goal接手推进_2026-12-03/other6_full_history_preparation_v1"/DAY) in Path(r["path"]).parents
                    for r in day_task["inputs"]),"UNEXPECTED_DAILY_PLAN_INPUT")
    final_names=("config.json","EXPECTED_READY.json","ORACLE_ROOT_ACCEPTANCE.json","REQUEST.json","RELEASE.json",
                 "ADOPTION.json","oracle","state","outputs")
    board_state={n:(board/n).exists() for n in final_names}
    day_run=run_plan(runtime,dayconf,policy,"daily52_exact_board_control")
    old=original["dry_runs"]["exact_registry"]
    checked(old["log"])
    checked(old["exit"])
    require(day_run["body"]==old["body"] and board_state=={n:(board/n).exists() for n in final_names},
            "DAILY_BOARD_IDENTITY_OR_OWNER_CHANGED")
    month_run=project_monthly_plan(runtime,monthly)
    month_root=Path(monthly["owner"])
    require(month_root.resolve()==month_root and board.resolve()==board
            and not (board.is_relative_to(month_root) or month_root.is_relative_to(board))
            and not Path(monthly["planned_state"]).exists() and not Path(monthly["planned_output"]).exists(),
            "ISOLATED_REAL_OWNER_COLLISION")
    known=read(MONTHLY/"wave15/live_month33/READBACK.json")
    latest=read(MONTHLY/"wave15/DAILY52_EXACT_BOARD_READBACK.json")
    proc=preflight_process()
    resources={
        "at":now(),"ps":proc,"machine":readback(["sysctl","hw.ncpu","hw.memsize"]),
        "memory_pressure":readback(["memory_pressure","-Q"]),"swap":readback(["sysctl","vm.swapusage"]),
        "load_average":readback(["uptime"]),
        "output_parent_volumes":{str(p):{"device":p.stat().st_dev,"free_bytes":shutil.disk_usage(p).free}
                                 for p in (month_root,board)},
        "wave15_month33_actual_phases":known["phases"],
        "daily51_reference_phases":read(MONTHLY/"wave15/CONTROL_EVIDENCE.json")["completed_daily51"]["phases"],
        "monthly_and_daily_declared_simultaneous_compute_cap":
            {"group_rss_bytes":3*GIB,"worker_threads":4,"product_cap_bytes":128*(1<<20),
             "required_shared_reserve_bytes":8*GIB,"real_concurrent_peak_observed":False},
        "oracle_stage_is_serial_before_pair_compute":True,
        "recheck_at_admission":True,
    }
    prereqs=terminal_signals(proc)
    require(not monthly["native_start"] and not day["production_ready"],"PRODUCTION_ACTIVATION_NOT_IN_SCOPE")
    output=save("PAIR_CONFIGURATION.json",{
        "status":"PREPARED_CONTROLS_HOLD_BEFORE_REAL_PRODUCTION",
        "effective_at":now(),"production_activation_allowed":False,"official_release_token":None,
        "installed_version":{"entry":pkg["sole_candidate_entry"],"manifest":pkg["installed_manifest"],
                             "path_binding_sha256":pkg["install_path_binding_sha256"],"scheduler":pin(runtime)},
        "frozen_pair":{"monthly":{"binding":pin(HERE/"MONTHLY_CONTROL.json"),"scope":MONTH,"path":str(month_root),
                                 "native_task_identity":monthly["native_task_identity"],
                                 "state":monthly["planned_state"],"outputs":monthly["planned_output"],
                                 "private_lock":"original bucket_33.lock held before native phase",
                                 "no_rescheduler_sqlite":True,"projection_dry_run":month_run},
                       "daily":{"scope":DAY,"registration":pin(dayfile),"board":str(board),
                                "raw_control_plan":pin(dayconf),"policy":pin(policy),"exact_native_plan":day_run,
                                "expected_structure_keys":71598,"expected_comparison_samples":72,
                                "final_native_identity":None,"final_controls_present":board_state,
                                "native_state":str(board/"state"),"expected_outputs":str(board/"outputs/real_first"),
                                "private_lock":str(board/"state/scheduler.lock"),
                                "resume_policy":day_task["resume_policy"],"max_attempts":day_task["max_attempts"]}},
        "inheritance":{"one_controller_opens_and_exclusively_flocks_original_queue_file":True,
                       "exact_existing_lock_path":latest["fresh_resource"]["path"] and
                              str(LANES/"v12-heavy.lock"),"controller_pass_fds_same_open_description_to_both":True,
                       "monthly":"fresh isolated -I -B interpreter calls installed load_supervisor, then phase(private_bucket_fd, production_lease_fd=fd, production_lease_path=original_path)",
                       "daily":"final config + exact policy via installed scheduler run --production-lease-fd <fd> --production-lease-path <canonical path>",
                       "remain_serial":"daily oracle projection & independent expected under the original scoped launcher before the overlap of worker compute",
                       "do_not_reopen_existing_legacy_lock_wrappers_inside_common_owner":True,
                       "controller_closes_after_wait_and_reads_original_native_terminals":True},
        "admission_gates":{"predecessors":prereqs,
                           "requires":["Tech192451 verified terminal and release; Cross032-040 verified terminal and release.",
                                       "Actual controller slot; preflight repeat of original no-owner checks; current host resource admission.",
                                       "Month33/2013 body SHA readback within exact allowable A97 frames; B checkpoint pins revalidated.",
                                       "Daily52 frozen projection, independent 72-row baseline, exact root acceptance and all Board final release controls.",
                                       "Read back finalized Board plan identity and versioned launcher registration under the original path policy.",
                                       "Bind daily fresh-only interrupted ownership treatment and do not reuse incomplete files in place."]},
        "host_resources":save("RESOURCE_OBSERVATION.json",resources),
        "recovery":{"month":"Preserve committed parts and original exits; use explicit checkpoint phase and remaining budget only after settling owned process chain.",
                    "day":"Fresh-only, one attempt. Settled success is independently checked, partial nonzero stays isolated, with original recover and separate new Board generation only if controller authorizes.",
                    "both":"Wait for terminal or attested reconciliation per lane, preserve successful sibling status, release common FD after last writer, require new reservation for retries."},
        "boundaries":{"no_market_payload_opened":True,"real_production_started":False,"real_lock_touched":False,
                      "formal_write":False,"version_switch":False,"api_used":False},
    })
    print(json.dumps(output,ensure_ascii=False))


if __name__=="__main__":
    main()
