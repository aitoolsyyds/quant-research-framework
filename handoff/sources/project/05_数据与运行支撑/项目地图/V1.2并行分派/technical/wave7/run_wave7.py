"""Frozen queue-order preparation, read-only reconciliation, and guarded future launch."""
from collections import Counter
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import traceback

import launch

prior,E,WORK=launch.prior,launch.E,launch.WORK
TECH=WORK.parent
PARALLEL=TECH.parent
WAVE6=TECH/"wave6"
sys.path.append(str(TECH/"wave5"))
from run_wave5 import append,now,one,worker


def no_duplicate(native):
    for wave in ("wave2","wave3","wave4","wave5","wave6"):
        owner=TECH/wave/f"2010_03_{native}"
        assert not any((owner/name).exists() for name in ("runs","native","READBACK.json"))
    assert not (launch.SCOPE/"runs"/str(native)).exists()
    return launch.duplicate_gate(native)


def live_state():
    owner=subprocess.run(["lsof","-Fp",str(prior.LOCK)],capture_output=True,text=True,check=False)
    ids=[int(row[1:]) for row in owner.stdout.splitlines() if row.startswith("p")]
    commands=[]
    if ids:
        commands=subprocess.check_output(["ps","-ww","-p",",".join(map(str,ids)),"-o","pid=,ppid=,state=,command="],text=True).splitlines()
    scope_paths=[
        ("fiscal_active_predecessor",PARALLEL/"fiscal/wave10/queue_wait.log"),
        ("monthly_queued_predecessor",PARALLEL/"monthly/wave9/QUEUE_ADMISSION.json"),
        ("daily_preflight_status",PARALLEL/"daily6/wave2/RESULT.json"),
    ]
    evidence={k:prior.pin(p) for k,p in scope_paths if p.is_file()}
    fiscal_exit=PARALLEL/"fiscal/wave10/queue_wait.exit"
    fiscal_complete=fiscal_exit.is_file() and fiscal_exit.read_text().strip()=="0"
    month=PARALLEL/"monthly/wave9/month61.43.2013"
    month_completed=[]
    for terminal in month.glob("**/RESULT.json"):
        x=prior.read(terminal)
        if x.get("status")=="PASS":
            month_completed.append(prior.pin(terminal))
    daily=prior.read(PARALLEL/"daily6/wave2/RESULT.json")
    ledger=launch.CTL/"验收记录.jsonl"
    ledger_pin=prior.pin(ledger)
    with ledger.open(encoding="utf-8") as stream:
        events=[json.loads(line) for line in stream]
    assert prior.pin(ledger)==ledger_pin
    official_month=any(r.get("event")=="MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2"
                       and "month61.43.2013" in r.get("slots",[]) for r in events)
    official_daily=any(r.get("event")=="OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"
                       and r.get("task_id")=="other39-daily6.50.2023"
                       and "other39-daily6.50.2023" in r.get("slots",[]) for r in events)
    # Watch the actual later receipts, not the historical preflight's unchanged status.
    staged_daily=PARALLEL/"daily6"
    completed_daily=[]
    for path in staged_daily.glob("wave*/RESULT.json"):
        r=prior.read(path)
        if r.get("status")=="PASS" and r.get("scope_id")=="other39-daily6.50.2023":
            comparison=r.get("independent_comparison")
            if isinstance(comparison,dict) and comparison.get("differences")==0:
                completed_daily.append(prior.pin(path))
    daily_cleared=official_daily or bool(completed_daily)
    st=prior.LOCK.stat()
    return dict(at=now(),lock_path=str(prior.LOCK),device=st.st_dev,inode=st.st_ino,
                observed_openers=ids,opener_commands=commands,scope_evidence=evidence,
                predecessor_fiscal_terminal_zero=fiscal_complete,monthly_43_2013_terminal_pass=month_completed,
                monthly_43_2013_official_event=official_month, daily_50_2023_official_event=official_daily,
                daily_50_2023_terminal_readbacks=completed_daily,
                daily_50_2023_preflight_only=daily.get("real_50_2023_launched") is False and not daily_cleared,
                daily_original_whitelist_denial=daily.get("original_whitelist_denied_new_scope"),
                position_ledger=ledger_pin,
                production_order_cleared=fiscal_complete and (bool(month_completed) or official_month) and daily_cleared)


def owner_inventory(missing):
    report=WORK/"original_owner_inventory"/"技术265进度_当前.json"
    summary=prior.read(report)
    snapshot=Path(summary["snapshot"])
    data=prior.read(snapshot)
    rows=[r for r in data["records"] if r["year"]=="2010" and r["native"] in missing]
    assert not rows, ("ORIGINAL_OWNER_HAS_UNRESOLVED_CANDIDATE",rows)
    # Search native-numbered READY/COMMIT/check paths outside the report's known owners as metadata only.
    roots=[prior.GOAL,prior.PIPE,TECH]
    args=["rg","--files",*(str(r) for r in roots),"-g","READY.json","-g","COMMIT.json","-g","CHECK_*.json",
          "-g","READBACK.json","-g","!**/public*/**","-g","!**/synthetic*/**"]
    found=subprocess.run(args,capture_output=True,text=True,check=False)
    assert found.returncode==0,found.stderr
    native_names=set(map(str,missing))
    matches=[]
    for line in found.stdout.splitlines():
        p=Path(line)
        ids=native_names.intersection(p.parts)
        basename=p.name
        if basename.startswith("CHECK_"):
            ids |= native_names.intersection({basename.removeprefix("CHECK_").removesuffix(".json")})
        if ids:
            matches.append(str(p))
    assert not matches, ("ADDITIONAL_NATIVE_OUTPUT_REQUIRES_REVIEW",matches)
    record=dict(at=now(), original_inventory=prior.pin(report), snapshot=prior.pin(snapshot),
                candidate_missing_natives=sorted(missing), original_scope_matching_rows=rows,
                additional_path_matches=matches, searched_paths=len(found.stdout.splitlines()),
                search_command=args, search_exit=found.returncode, recoverable_complete_price265_native_years=0,
                payload_reads=0)
    prior.write(WORK/"READ_ONLY_INVENTORY.json",record)
    return record


def stage():
    item,ctx=launch.context()
    old,scope,target,_,oracle,wanted,_,oracle_exit=ctx
    previous=prior.read(WAVE6/"RESULT.json")
    assert previous["status"]=="PASS" and previous["formal_bucket_years_added"]==0
    for ref in previous["outputs"]:
        assert prior.pin(Path(ref["path"]))==ref
    covered=previous["local_coverage"]
    assert covered["verified_keys"]==568168 and covered["earlier_checked_frozen_samples"]==56
    frozen=target["targets"]
    full=prior.pin(prior.GOAL/"technical_full_history_scope_v1"/"BUCKET_YEAR_SCOPE.json")
    partition,=(r for r in prior.read(Path(full["path"]))["rows"] if r["scope_id"]==prior.SCOPE_ID)
    jobs={str(r["native"]):r for r in E.original.doc(partition["year_scope"])["jobs"] if r["native"]%64==prior.BUCKET}
    assert set(frozen)==set(jobs) and len(frozen)==partition["native_years"]==38
    assert target["component_keys"]==partition["keys"]==2877496
    verified=set(covered["verified_natives"])
    missing=sorted(set(map(int,frozen))-verified)
    assert missing==covered["remaining_natives"] and tuple(missing[:2])==launch.CANDIDATES
    for n in frozen:
        assert E.digest(frozen[n])==jobs[n]["observation_dates_sha256"]
        assert 316*len(frozen[n])==jobs[n]["component_keys"]
    assert len(wanted)==56 and all(int(r["key"][1].split(":")[1]) in verified for r in wanted)
    prior_pilot=E.verify_native(item,107907,ctx)
    assert prior_pilot["keys"]==79632 and prior_pilot["samples"]==16
    inspection=owner_inventory(missing)
    original_queue=prior.pin(prior.GOAL/"technical_generic_execution_queue_v1"/"run.py")
    assert "for sid in sorted(target['targets'],key=int):" in Path(original_queue["path"]).read_text()
    approved=prior.pin(old/"PRODUCTION_RELEASE.json")
    assert prior.read(Path(approved["path"]))["status"]=="EXPECTED_NATIVE0_BOUND_NOT_PRODUCTION_PASS"
    index=E.original.doc(scope["native_index"])
    part_ids={r["path"]:r for r in scope["parts"]}
    plan=[]
    for n in launch.CANDIDATES:
        no_duplicate(n)
        launch.stage(n,item,ctx)
        m=launch.check_manifest(n)
        days=m["target_days"]
        windows=[r for r in index["observations"][str(n)]["windows"] if r["day_start"]<=days[-1]]
        assert windows and all(r["part_sha256"]==part_ids[r["path"]]["sha256"] for r in windows)
        plan.append(dict(native=n,original_numeric_samples=len(m["prespecified_keys"]),
            original_job_days=len(days),keys=m["component_keys"],blocks=m["blocks"],
            max_segments=m["compute_phases_at_most"],approved_prepared_windows=len(windows),
            first_indexed_native_date=min(r["day_start"] for r in windows),
            dates_sha=jobs[str(n)]["observation_dates_sha256"],manifest=prior.pin(launch.configure(n)/"PREFLIGHT.json")))
    disk=shutil.disk_usage(WORK)
    assert disk.free >= (8<<30)+(512<<20)
    queue=live_state()
    prior.write(WORK/"STARTUP.json",dict(
        at=now(),scope_id=prior.SCOPE_ID,stage_command=list(sys.orig_argv),
        frozen_partitions=full,frozen_target=prior.pin(old/"TARGETS.json"),fixed_oracle=prior.pin(old/"EXPECTED_READY.json"),
        source_prepared_parts=scope["parts"],source_release=approved,oracle_native_exit=oracle_exit,
        original_queue_priority=original_queue,selection_order="ascending native id, skipping exactly the nine previously checked",
        earlier_verified=sorted(verified),earlier_verified_keys=covered["verified_keys"],
        original_sample_axis=len(wanted),remaining_before=missing,remaining_before_keys=covered["remaining_keys"],
        read_only_inventory=prior.pin(WORK/"READ_ONLY_INVENTORY.json"),
        read_only_historical_pilot=prior_pilot,prior_wave6=prior.pin(WAVE6/"RESULT.json"),
        no_collision_verified=True,queued_candidates=plan,planned_candidate_keys=sum(r["keys"] for r in plan),
        lock_wait_observation=queue,resources=dict(free_disk=disk.free,original_per_native_rss_cap=prior.CAP,
                                                  threads=2,original_per_native_output_cap=256<<20,
                                                  max_new_blocks_per_native_phase=12,
                                                  final_target_blocks_per_native=63)))
    print(f"{now()} read-only verified 79632 existing keys; staged original next securities {launch.CANDIDATES}")


def run():
    start=prior.read(WORK/"STARTUP.json")
    state=live_state()
    if not state["production_order_cleared"]:
        print(json.dumps(dict(status="QUEUED_PREDECESSORS_NOT_CLEARED_NO_LOCK_ATTEMPT",evidence=state),
                         ensure_ascii=False))
        return 75
    try:
        with launch.compute_lease() as lease:
            stat=os.fstat(lease.fileno())
            assert (stat.st_dev,stat.st_ino)==(state["device"],state["inode"])
            for r in start["queued_candidates"]:
                assert prior.pin(Path(r["manifest"]["path"]))==r["manifest"]
                no_duplicate(r["native"])
            append("LOCK_ACQUIRED",pid=os.getpid(),identity=prior.process_identity(os.getpid()),
                   path=str(prior.LOCK),device=stat.st_dev,inode=stat.st_ino,command=list(sys.orig_argv))
            try:
                for native in launch.CANDIDATES:
                    one(lease,native)
                append("ALL_READ_BACK")
            except BaseException as exc:
                append("ERROR",native=native,error=repr(exc),trace=traceback.format_exc())
                raise
            finally:
                append("LEAVING_LOCK_CONTEXT")
    except BlockingIOError:
        print("SHARED_LOCK_BUSY_NO_CANDIDATE_STARTED")
        return 75
    return 0


if __name__=="__main__":
    command,=sys.argv[1:]
    sys.exit({"stage":stage,"run":run}[command]())
