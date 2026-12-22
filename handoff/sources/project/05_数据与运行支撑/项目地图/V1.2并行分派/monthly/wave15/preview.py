"""Prepare and run read-only native plan checks under the Wave 15 directory."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
ROOT = LANES.parents[2]
FACTORS = ROOT / "因子研究与量化选股"
HIST = FACTORS / "Goal接手推进_2026-12-03"
FORMAL = FACTORS / "中控/新中控接手_2026-12-01"
LOCK = LANES / "v12-heavy.lock"
FROZEN = HIST / "other6_full_history_preparation_v1"
PY = ROOT / ".venv-qlib/bin/python"
M33, D51, D52 = "month61.33.2012", "other39-daily6.51.2023", "other39-daily6.52.2023"
EVENT = "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"
GIB = 1 << 30
HEADER = {"schema_version":1,"stage":"calculation_correctness_only","efficacy_authorized":False}
BLOCK = 'raise SystemExit(78)  # Control-plan review. No adapter or data is invoked.\n'


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def now():
    return datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()


def pin(path):
    path=Path(path)
    raw=path.read_bytes()
    return {"path":str(path),"sha256":sha256(raw).hexdigest(),"bytes":len(raw)}


def checked(ref):
    path=Path(ref["path"])
    require(pin(path)==ref,"PIN_CHANGED "+str(path))
    return path


def read(path):
    return json.loads(Path(path).read_bytes())


def seal(path, data):
    require(path.parent.resolve().is_relative_to(HERE),"OUTPUT_OUTSIDE_WAVE15")
    with path.open("x") as f:
        json.dump(data,f,ensure_ascii=False,indent=2)
        f.write("\n")


def snapshot_formal():
    events=FORMAL/"验收记录.jsonl"
    axis=FORMAL/"阶段进度百分比_当前.json"
    first=pin(events),pin(axis)
    rows=list(map(json.loads,events.read_bytes().splitlines()))
    totals=read(axis)
    require(first==(pin(events),pin(axis)),"FORMAL_INDEX_CHANGED_DURING_READ")
    chosen=[r for r in rows if r.get("event")==EVENT]
    daily=totals["OTHER39_daily6_formal_axis_current"]
    require(len({r["task_id"] for r in chosen})==len(chosen)==daily["accepted_bucket_years"]
            and sum(r["keys"] for r in chosen)==daily["accepted_keys"],"FORMAL_DAILY_COUNT_MISMATCH")
    queue=HIST/"daily6_future318_continuation_v2/QUEUE.json"
    ordered=read(queue)["tasks"]
    i=ordered.index(D51)
    require(ordered[i-1:i+3]==["other39-daily6.50.2023",D51,D52,"other39-daily6.53.2023"],"FROZEN_DAILY_ORDER_DRIFT")
    booked={r["task_id"] for r in chosen}
    remaining=[item for item in ordered if item not in booked]
    require(D52 not in booked and remaining[:1]==([D52] if D51 in booked else [D51]),"NEXT_DAILY_SCOPE_CHANGED")
    month=[r for r in rows if r.get("task_id")==M33 or M33 in (r.get("slots") or []) or
           r.get("bucket_year") in {M33,"33_2012"}]
    require(not month,"MONTHLY_ALREADY_FORMALLY_PRESENT")
    return {
        "events":first[0],"progress":first[1],"queue":pin(queue),"queue_around_target":ordered[i-2:i+3],
        "daily_axis":daily,"monthly_axis":totals["MONTH61_formal_axis_current"],
        "fiscal_axis":totals["FISCAL162_formal_axis_current"],
        "daily51_finalized_formally":D51 in booked,"daily52_finalized_formally":D52 in booked,
        "first_unbooked_daily_queue_scope":remaining[0],"monthly33_current_append_events":len(month),
    }


def daily51_terminal():
    lane=LANES/"daily6/wave6"
    p=lane/"RESULT.json"
    report=read(p)
    separate=read(lane/"DAILY51_FINAL_READBACK.json")
    candidate=checked(separate["candidate"])
    require(report["status"]=="PASS" and report["scope_id"]==D51
            and separate["status"]=="PASS_DAILY51_NATIVE_CANDIDATE_AND_PRIVATE_REPLAY"
            and read(candidate)["status"]=="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION","D51_RESULT_CHANGED")
    phases={}
    for role in ("compute","check"):
        sig=report["native"][role]["exit"]
        term=read(checked(sig))
        require(term["native_exit"]==term["supervisor_exit"]==0,"D51_NONZERO "+role)
        phases[role]={"exit":sig,"peak_group_rss_sampled":term.get("peak_group_rss_sampled"),
                      "wall_seconds":term.get("wall_seconds"),"adapter_pid":term["adapter_pid"]}
    scheduler=read(checked(report["scheduler_exit"]))
    require(scheduler["native_exit"]==0,"D51_SCHEDULER_NONZERO")
    require(report["structure"]["checked"]==63930 and report["independent_comparison"]["checked"]==72
            and report["structure"]["differences"]==report["independent_comparison"]["differences"]==0,
            "D51_EXPECTED_COVERAGE_CHANGED")
    release=separate["lease_release"]
    require(checked(release["result"])==p and checked(release["candidate"])==candidate
            and release["event"]=="SHARED_HEAVY_RELEASED","D51_RELEASE_CHANGED")
    receipt=read(checked(report["receipt"]))
    return report, {
        "result":pin(p),"independent_readback":pin(lane/"DAILY51_FINAL_READBACK.json"),
        "candidate":pin(candidate),"final_real_identity":receipt["task_identity"],
        "native_scheduler_exit":report["scheduler_exit"],"phases":phases,"release":release,
        "keys":63930,"B_samples":72,"differences":0,
    }


def daily52_controls():
    prep=FROZEN/D52/"execution_v1"
    matrix=FROZEN/"ALL_SCOPE_READY.json"
    selection,=(r for r in read(matrix)["records"] if r["task"]==D52)
    p=prep/"READY.json"
    ready=read(p)
    n=checked(ready["first_bucket_plan"])
    plan=read(n)
    checks=checked(ready["sample_plan"])
    sample=read(checks)
    projection=read(prep/"PROJECTION_SCOPE.json")
    require(n==prep/"PLAN.json" and checked(selection["scope"])==prep.parent/"PRESPECIFIED_SCOPE.json"
            and projection["plan"]==ready["first_bucket_plan"] and projection["samples"]==ready["sample_plan"],
            "D52_FROZEN_BINDINGS_CHANGED")
    require(selection["keys"]==ready["full_keys"]==plan["output_keys"]==71598 and selection["samples"]==72
            and sample["sample_count"]==72 and len(sample["samples"])==72,"D52_FROZEN_COUNTS_CHANGED")
    require(plan["scope"]["bucket"]==52 and str(plan["scope"]["year"])=="2023"
            and plan["execution_enabled"] is False and plan["existing_cache_reused"]
            and plan["projected_raw_archive_bytes"]==0 and plan["market_or_qualification_body_reads"]==0,
            "D52_FREEZE_PERMISSION_CHANGED")
    require(all(isinstance(ref["bytes"],int) and re.fullmatch(r"[0-9a-f]{64}",ref["sha256"])
                for ref in plan["parts"]), "D52_INVALID_PREPARED_POINTERS")
    present={name:(prep/name).exists() for name in ("PROJECTION.json","EXPECTED_CANDIDATE.json","EXPECTED_READY.json",
                                                    "ORACLE_ROOT_ACCEPTANCE.json","ORACLE_TERMINAL.json")}
    board=FACTORS/"V1.2全量验收"
    owners=list(board.glob("*52*2023*")) + list(board.glob("*2023*52*"))
    native=HIST/"other6_native_52_2023_v1"
    approved_ref=[pin(p),pin(n),pin(checks),selection["scope"],pin(prep/"PROJECTION_SCOPE.json")]
    return {
        "original_daily_packet":approved_ref,"matrix":pin(matrix),"selection":selection,
        "existing_prepared_parts":len(plan["parts"]),"prepared_part_bodies_opened":0,
        "candidate_frames":plan["exact_candidate_frame_count"],"logical_encoded_bytes":plan["logical_encoded_bytes"],
        "prepared_target_ref_preserved":ready["targets"],"keys":71598,"B_samples":72,
        "scope_caps":plan["caps"],"expected_staging_presence":present,
        "native_B_directory_exists":(FROZEN/"native"/D52).exists(),"historical_native_owner_exists":native.exists(),
        "matching_board_owner_names":sorted({str(x) for x in owners}),
        "authorized_to_run":False,"runtime_task_identity":None,
    }


def predecessors():
    fiscal_ref=LANES/"fiscal/wave11/DAILY6_FISCAL_TERMINAL.json"
    fiscal=read(fiscal_ref)
    require(fiscal["status"]=="PASS_FISCAL_REAL_NATIVE_AND_B_TERMINAL" and
            fiscal["shared_lock_released"] and fiscal["exit_code"]==0,"FISCAL_TERMINAL_CHANGED")
    tech7=LANES/"technical/wave7/TRIALS.jsonl"
    old_tech=[r for r in map(json.loads,tech7.read_bytes().splitlines()) if r["event"]=="LEAVING_LOCK_CONTEXT"]
    require(old_tech,"TECH_W7_RELEASE_MISSING")
    cross4=LANES/"cross26/wave4/RESULT.json"
    old_cross=read(cross4)
    require(old_cross["both_native_exit_codes"]==[0,0] or
            set(old_cross["both_native_exit_codes"].values())=={0},"CROSS_016_024_NOT_PASSING")
    tech8=LANES/"technical/wave8/RESULT.json"
    tech=read(tech8)
    cross6=LANES/"cross26/wave6/RESULT.json"
    later=read(cross6)
    contract=later["slot_contract"]
    native_scope="tech265.03.2010.SHARADAR:192451"
    require(contract["ordered_predecessors"]==[fiscal["scope"],M33,D51,native_scope],
            "CROSS_032_040_SLOT_CONTRACT_CHANGED")
    reservation=LANES/"cross26/wave6/COORDINATOR_SLOT.json"
    activities=LANES/"daily6/wave6/ACTIVITY.jsonl"
    latest=[r for r in map(json.loads,activities.read_bytes().splitlines()) if r["event"]=="ACTUAL_PREDECESSOR_STATE"][-1]
    month=latest["monthly"]
    return {
        "technical_wave7":{"ref":pin(tech7),"release_at":old_tech[-1]["at"]},
        "cross_016_024":{"ref":pin(cross4),"native_exit_codes":old_cross["both_native_exit_codes"],
                         "release":old_cross["released"]},
        "fiscal_201712_201801":{"ref":pin(fiscal_ref),"native_pair_exit":fiscal["exit_code"],
                                "released":fiscal["shared_lock_released"]},
        "prior_monthly_reservation_at_D51":{"at":latest["at"],"ready":month["ready"],
                                            "staged_only":month.get("staged_only"),"trace":pin(activities)},
        "technical_192451":{"ref":pin(tech8),"observed_prepared":tech["ready_for_future_production"],
                            "known_wave8_result_starts_production":tech["production_started"],
                            "owner_generation_terminal_files":[str(p) for p in tech8.parent.rglob("*exit.json")]},
        "cross_032_040":{"ref":pin(cross6),"authorized_slot_file_present":reservation.exists(),
                         "requires_resolved":contract["ordered_predecessors"],"contract":contract["per_predecessor_disposition"]},
        "pair_slot_opened_or_reserved_by_this_wave":False,
    }


def observe_resources():
    target={"monthly_owner_parent":MONTHLY/"wave10", "future_daily_board_parent":FACTORS/"V1.2全量验收"}
    def collect(argv):
        r=subprocess.run(argv,capture_output=True,text=True,timeout=12)
        return {"argv":argv,"exit":r.returncode,"stdout":r.stdout,"stderr":r.stderr}
    owner=collect(["lsof","-nP","-t","--",str(LOCK)])
    ps=collect(["ps","-ww","-axo","pid,ppid,stat,rss,pcpu,command"])
    tokens=("month61.33.2012","other39-daily6.51.2023","other39-daily6.52.2023",
            "cross26/wave6","technical/wave8","fiscal/wave11/")
    trace=[]
    for line in ps["stdout"].splitlines()[1:]:
        pid,ppid,stat,rss,cpu,cmd=line.strip().split(maxsplit=5)
        if "Python" in cmd.split()[0] and any(token in cmd for token in tokens):
            trace.append({"pid":int(pid),"parent":int(ppid),"stat":stat,"rss_kib":int(rss),"cpu_pct":float(cpu),"command":cmd})
    lock=LOCK.stat()
    return {"at":now(),"lock":{"path":str(LOCK),"inode":lock.st_ino,"device":lock.st_dev,"lsof":owner,
                              "openers":[int(line) for line in owner["stdout"].splitlines() if line.isdecimal()],
                              "acquisition_attempted":False},
            "matching_real_python_processes":trace,"hw":collect(["sysctl","hw.ncpu","hw.memsize"]),
            "load":collect(["uptime"]),"swap":collect(["sysctl","vm.swapusage"]),
            "memory_pressure":collect(["memory_pressure","-Q"]),"vm_stat":collect(["vm_stat"]),
            "volumes":{k:dict(path=str(p),device=p.stat().st_dev,free_bytes=shutil.disk_usage(p).free)
                       for k,p in target.items()},
            "arithmetic_pair_compute_cap":{"rss_bytes":3*GIB,"threads":4,"output_bytes":128*(1<<20),
                                            "shared_disk_floor_bytes":8*GIB,"runtime_overlap_tested":False}}


def subprocess_receipt(label,argv,expected):
    started=now()
    begin=time.monotonic()
    p=subprocess.Popen(argv,stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        out,err=p.communicate(timeout=40)
    except subprocess.TimeoutExpired:
        p.kill()
        p.communicate()
        raise
    stdout,stderr=HERE/f"{label}.stdout",HERE/f"{label}.stderr"
    with stdout.open("x") as stream:
        stream.write(out)
    with stderr.open("x") as stream:
        stream.write(err)
    record={"argv":argv,"pid":p.pid,"native_exit":p.returncode,"expected_exit":expected,"started":started,
            "wall_seconds":time.monotonic()-begin,"stdout":pin(stdout),"stderr":pin(stderr),
            "real_workers_started":False,"production_lock_passed":False}
    seal(HERE/f"{label}.exit.json",record)
    require(p.returncode==expected, f"{label} native exit {p.returncode}: {out} {err}")
    return record, json.loads(out)


def project_config(name, task, work, comparison, controls):
    root=HERE/name
    root.mkdir()
    entry=root/"control_only.py"
    with entry.open("x") as f:
        f.write(BLOCK)
    output=root/"unwritten_outputs"/"candidate"
    state=root/"unwritten_state"
    task = task | {"cwd":str(root),"inputs":controls,"outputs":[str(output)],"resource_class":"production",
                   "check_resource_class":"comparison"}
    prefix=[str(PY),"-B","-u",str(entry)]
    classes={"production":work,"comparison":comparison}
    policy=HEADER | {"state_dir":str(state),"output_roots":[str(output.parent)],"entries":[]}
    for stage, key, klass in (("compute","command","production"),("check","check_command","comparison")):
        task[key]=[*prefix,stage,str(output)]
        bounded={k:v for k,v in classes[klass].items() if k!="lane"}|{"timeout_seconds":task["timeout_seconds"]}
        policy["entries"].append({"role":stage,"argv_prefix":prefix,"tail_regex":[stage,re.escape(str(output))],
                                  "cwd":str(root),"pins":[pin(PY),pin(entry)],"limits":bounded,
                                  "checkpoint_safe":stage=="compute" and task["resume_policy"]=="checkpoint",
                                  "output_schema":"validator_receipt_v1" if stage=="check" else "declared_outputs_v1"})
    config=HEADER|{"scope":{"scope_id":task["id"],"source_review_only":True,"production_approved":False},
                   "resource_limits":{"production_slots":1,"comparison_slots":1,"memory_budget_bytes":max(work["rss_bytes"],comparison["rss_bytes"]),
                                      "min_free_disk_bytes":8*GIB,"classes":classes},"tasks":[task]}
    seal(root/"config.json",config)
    seal(root/"policy.json",policy)
    return root/"config.json",root/"policy.json",state,output.parent


def main():
    package=read(MONTHLY/"wave14/RESULT.json")
    entry=checked(package["sole_candidate_entry"])
    manifest=checked(package["installed_manifest"])
    installed=entry.parent/"scheduler_v2/pipeline.py"
    expected=read(manifest)["files"]["scheduler_v2/pipeline.py"]
    require(pin(installed)["sha256"]==expected["sha256"],"INSTALLED_NATIVE_PIPELINE_DRIFT")
    snapshot=snapshot_formal()
    baseline, d51=daily51_terminal()
    d52=daily52_controls()
    queue=predecessors()
    resource=observe_resources()
    seal(HERE/"RESOURCE_SNAPSHOT.json",resource)
    pin_args=["--manifest-sha256",package["installed_manifest"]["sha256"],
              "--path-sha256",package["install_path_binding_sha256"]]
    verify, version=subprocess_receipt("installed_runtime",[str(PY),"-I","-B",str(entry),"verify-runtime",*pin_args],0)
    month_readback, month_stats=subprocess_receipt("monthly_bound_preflight",
                                                 [str(PY),"-I","-B",str(entry),"monthly",*pin_args],0)
    require(month_stats["scope"]==M33 and not month_stats["production_start_authorized_by_this_readback"],
            "MONTH33_ORIGINAL_CONTROL_CHANGED")
    old_month=read(MONTHLY/"wave10/RESULT.json")
    node_path=checked(old_month["exact_isolated_node"])
    node=read(node_path)
    require(node["identity"]==month_stats["identity"],"MONTHLY_FROZEN_BINDING_NOT_EQUAL")
    prepared_cwd=Path(node["task"]["cwd"])
    verify_dispatch=[str(PY),"-B",str(installed)]
    # The completed daily run is immutable here. Its exact plan points only to small control JSON.
    board_config=checked(baseline["config"])
    board_policy=checked(baseline["policy"])
    completed=read(board_config)
    past,=completed["tasks"]
    allowed={"REQUEST.json","EXPECTED_READY.json","ADOPTION.json","ORACLE_ROOT_ACCEPTANCE.json","RELEASE.json","PLAN.json","policy.json"}
    require(past["id"]==D51 and {Path(r["path"]).name for r in past["inputs"]}==allowed,
            "D51_FINAL_PLAN_HAS_UNREVIEWED_INPUT")
    projections=[
        ("monthly_33_native_plan",node["task"],node["work_resource"],node["check_resource"],
         [pin(node_path),old_month["ready_only_preflight"],old_month["future_B_adapter_preflight"]]),
        ("daily_52_native_plan",past|{"id":D52},
         completed["resource_limits"]["classes"]["daily6"],
         completed["resource_limits"]["classes"]["comparison"],d52["original_daily_packet"]),
    ]
    results={}
    for label,task,compute,check,source in projections:
        config,policy,state,out=project_config(label,task,compute,check,source)
        native,body=subprocess_receipt(label,[*verify_dispatch,"--config",str(config),"--policy",str(policy),"plan"],0)
        require(body["dry_run"] and len(body["tasks"])==1 and body["tasks"][0]["id"]==task["id"]
                and not state.exists() and not out.exists(),"NATIVE_CONTROL_PREVIEW_SIDE_EFFECT")
        results[label]={"native":native,"result":body,"config":pin(config),"policy":pin(policy),
                        "preview_identity_only":True,"executable_production_binding":False}
    native51, past_body=subprocess_receipt("daily_51_exact_completed_plan",
                                          [*verify_dispatch,"--config",str(board_config),"--policy",str(board_policy),"plan"],0)
    require(past_body["dry_run"] and past_body["tasks"][0]["identity"]==d51["final_real_identity"],
            "D51_INSTALLED_PIPELINE_REAL_IDENTITY_DRIFT")
    require((prepared_cwd/"native_state").exists() is month_stats["prepared_state_exists"]
            and Path(month_stats["expected_output_path"]).exists() is month_stats["prepared_output_exists"],
            "MONTH33_STATE_CHANGED_DURING_PREFLIGHT")
    require(snapshot_formal()==snapshot,"FORMAL_STATE_CHANGED_DURING_READBACK")
    seal(HERE/"CONTROL_EVIDENCE.json",{
        "status":"PASS_CONTROL_PLANS_SHARED_ACTIVATION_PENDING","at":now(),"formal":snapshot,
        "completed_daily51":d51,"unexecuted_daily52":d52,"unexecuted_monthly33":month_stats,
        "predecessors":queue,"resource":pin(HERE/"RESOURCE_SNAPSHOT.json"),
        "installed_runtime":{"native":verify,"body":version},"monthly_bound_readback":month_readback,
        "projected_native_plan_checks":results,"completed_daily51_exact_plan":{"native":native51,"result":past_body},
        "production_started":False,"real_production_lock_opened":False,
        "raw_market_or_prepared_payload_opened":False,"formal_write":False})
    print(json.dumps(pin(HERE/"CONTROL_EVIDENCE.json"),ensure_ascii=False))


if __name__=="__main__":
    main()
