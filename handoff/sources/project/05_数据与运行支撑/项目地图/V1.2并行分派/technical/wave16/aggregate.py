"""Validate and summarize successful alternating native trials without changing any pair output."""
from hashlib import file_digest
import json
from pathlib import Path
from statistics import median
import sys

from orchestrate import HERE, ORDERS, WAVE15_SHA, atomic_create


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return dict(path=str(path), bytes=path.stat().st_size, sha256=file_digest(stream,"sha256").hexdigest())


def check(condition,message):
    if not condition:
        raise ValueError(message)


def stats(data):
    return dict(n=len(data), median=median(data), min=min(data), max=max(data)) if data else dict(n=0)


def verify_pins(obj):
    for pin_obj in obj:
        check(pin(Path(pin_obj["path"]))==pin_obj,"ARTIFACT_DRIFT "+pin_obj["path"])


def pair(path, order, baseline):
    doc=read(path)
    check(doc["status"]=="PASS" and doc["scope"]==baseline["scope"] and doc["exact_prefix_blocks"]==48 and
          doc["fresh_compared_blocks"]==12 and doc["corresponding_fresh_keys"]==15168 and
          doc["corresponding_physical_files"]==84 and doc["formal_key_count_delta"]==0 and doc["shared_lock_attempts"]==0,
          "EXACT_CUMULATIVE_TRIAL_SCOPE")
    check(doc["original_B"]["structure"]==dict(mode="full",checked=79632,expected=79632,differences=0) and
          doc["original_B"]["numeric"]["checked"]==0 and doc["independent_B_cache_reads"]==0,
          "ORIGINAL_B_SCOPE_UNCHANGED")
    active=doc["hot_cache_activity"]
    check(active["status"]=="HIT" and active["fallbacks"]==0 and active["loaded"]==3 and active["write_bytes"]==0 and
          active["counts"]["ht_hits"]==192 and active["counts"]["stc_hits"]==48 and active["snapshot_after"]==doc["handoff_sha"],
          "EXACT_HOT_ROUTE_COUNTS")
    verify_pins([doc[k] for k in ("independent_pair","independent_pair_exit","original_B_hash","handoff_sha")])
    independence=read(Path(doc["independent_pair"]["path"]))
    baseline_check=read(Path(baseline["independent_pair"]["path"]))
    immutable=("keys","dates","states","row_sha","table_sha_values","accepted_reference")
    expected=[{k:b[k] for k in immutable} for b in baseline_check["blocks"]]
    check(independence["status"]=="PASS" and [{k:b[k] for k in immutable} for b in independence["blocks"]]==expected,
          "CANONICAL_KEYS_STATES_TABLES_MATCH_ALL_OTHER_PAIRS")
    processes={}
    for name,execution in doc["execution"].items():
        verify_pins([execution["process"],execution["record"]])
        run=read(Path(execution["process"]["path"]))
        check(run["pid"]==execution["pid"] and run["exit"]==execution["exit"]==0 and run["watchdog"] is None,
              "MANAGED_ACTUAL_WAIT "+name)
        processes[name]=run
    starts=tuple(sorted(("cold","hot"),key=lambda case:processes[case+"_phase"]["started_at"]))
    check(starts==order,"ACTUAL_PHASE_ORDER")
    if path.parent != HERE.parent/"wave15":
        job=path.parent.name
        check(tuple(doc["order"])==order and doc["pair"]==job,"DECLARED_VS_ACTUAL_PAIR_ORDER")
        pending=path.parent/"PARENT_WAIT.jsonl"
        waits=[json.loads(line) for line in pending.read_text().splitlines()]
        check(len(waits)==7 and all(x["exit"]==0 for x in waits) and waits[-1]["name"]=="finalize",
              "REAL_DRIVER_WAIT_FOR_ALL_STEPS")
        parent_wait=pin(pending)
    else:
        job="wave15_pair_01"
        parent_wait=None
    case_load={}
    for case in ("cold","hot"):
        samples=processes[case+"_phase"].get("overlapping_process_load",[])
        case_load[case]=dict(samples=len(samples),host_one_minute_load=stats([x["load_average"][0] for x in samples]),
            peer_cpu_percent_top10=stats([sum(p["cpu_percent"] for p in x["active_peers"]) for x in samples]),
            peer_pids=sorted({p["pid"] for x in samples for p in x["active_peers"]}))
    return dict(pair=job,order=list(order),receipt=pin(path),parent_wait=parent_wait,
        exit_codes={n:v["exit"] for n,v in processes.items()},measurements=doc["measurement"],
        speed=doc["paired_delta"], original_B_wall_s=doc["original_B_read_only_wall_s"],warm_snapshot=doc["handoff_sha"],
        overlap=case_load,legacy_host_thread_sample=doc.get("host_thread_sample"),
        pids={n:v["pid"] for n,v in processes.items()},
        cache_target_hits=dict(ht=192,stc=48,fallbacks=0),independent_pair=doc["independent_pair"],
        original_B=doc["original_B"])


def summarize(group):
    scalar_keys=("native_phase_wall_s","restart_worker_outer_s","first_landing_plus_restart_worker_outer_s",
                 "prepare_worker_outer_s","cache_preparation_wall_s","cache_first_atomic_publication_wall_s",
                 "phase_cache_read_wall_s","native_phase_cpu_s","in_worker_verification_s","restart_worker_peak_rss")
    paired_keys=scalar_keys[:3]
    return dict(pair_count=len(group),pairs=[x["pair"] for x in group],
        measurements_by_side={side:{k:stats([x["measurements"][side][k] for x in group]) for k in scalar_keys}
                              for side in ("cold","hot")},
        paired_reductions={k:{measure:stats([x["speed"][k][measure] for x in group])
                             for measure in ("saved_s","reduction_percent")} for k in paired_keys},
        original_B_wall_s=stats([x["original_B_wall_s"] for x in group]))


def main():
    command,=sys.argv[1:]
    check(command in {"interim","final"},"INTERIM_OR_FINAL")
    baseline_path=HERE.parent/"wave15/RESULT.json"
    check(pin(baseline_path)["sha256"]==WAVE15_SHA,"PINNED_WAVE15")
    baseline=read(baseline_path)
    rows=[pair(baseline_path,("cold","hot"),baseline)]
    for i,order in enumerate(ORDERS,2):
        folder=HERE/f"pair_{i:02d}"
        path=folder/"RESULT.json"
        waits=folder/"PARENT_WAIT.jsonl"
        if not path.is_file() or not waits.is_file() or len(waits.read_text().splitlines())!=7:
            break
        rows.append(pair(path,order,baseline))
    total=1+len(ORDERS)
    driver_path=HERE/"DRIVER_RESULT.json"
    driver=read(driver_path) if driver_path.is_file() else None
    if command=="final":
        check(driver is not None and ((driver["status"]=="PASS" and len(rows)==total) or driver["status"]=="ISSUES"),
              "FINAL_REQUIRES_ACTUAL_DRIVER_TERMINAL")
    sources=[row["warm_snapshot"]["path"] for row in rows]
    check(len(set(sources))==len(rows),"PRIVATE_CACHE_OWNERS_ARE_DISTINCT")
    delta=[x["speed"]["restart_worker_outer_s"]["saved_s"] for x in rows]
    issue=driver if driver and driver["status"]=="ISSUES" else None
    failure=None
    if issue:
        folder=HERE/issue["pair"]
        failure=dict(driver=pin(driver_path),parent_wait=pin(folder/"PARENT_WAIT.jsonl"))
        for item in (folder/"runs"/(issue["step"]+".json"),folder/"runs"/(issue["step"]+".stderr")):
            if item.exists():
                failure[item.suffix[1:]]=pin(item)
    summary=dict(status=("PASS" if len(rows)==total and not issue else "ISSUES" if issue else "IN_PROGRESS"),
                 task_keys=["F03-03"],completed_pairs=len(rows),new_completed_pairs=len(rows)-1,target_pairs=total,
                 comparison_scope=baseline["scope"],baseline_wave15=pin(baseline_path),pair_results=rows,
                 source_frame=baseline["scope"]["frame"],protocol=pin(HERE/"PLAN.json"),
                 driver=pin(driver_path) if driver else None,terminal_failure=failure,
                 aggregate=summarize(rows),cold_then_hot=summarize([r for r in rows if r["order"]==["cold","hot"]]),
                 hot_then_cold=summarize([r for r in rows if r["order"]==["hot","cold"]]),
                 variation=dict(restart_wall_saved_s=stats(delta),hot_faster_pairs=sum(s>0 for s in delta),
                                all_fallbacks_in_successful_trials=0,whole_year_or_other_securities_unmeasured=True),
                 inference_limits=["Same 48-block prefix and next 12 blocks for one security-year.",
                   "First publication accounts for landing precomputed trajectories, not deriving them.",
                   "Native process orders alternated with normal OS page cache and naturally changing peer loads.",
                   "Wave15 used the same compute configuration with a different sampling wrapper. Wave16 collected per-stage overlapping load approximately every 15 seconds.",
                   "Original B uses zero prespecified arithmetic samples for this security. All 84 fresh tables and canonical row digests were compared.",
                   "No inference about a full security-year, fleet or completion date."],
                 formal_keys_added=0,shared_production_lock_attempted=False,api_used=False)
    target=HERE/("RESULT.json" if command=="final" else f"INTERIM_{len(rows):02d}.json")
    atomic_create(target,summary)
    print(json.dumps(pin(target),ensure_ascii=False),flush=True)


if __name__=="__main__":
    main()
