"""Re-read the oldest detached MONTH61 retained checkpoint without running A."""
from collections import Counter
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
ROOT = HERE.parents[4]
FACTOR = ROOT / "因子研究与量化选股"
HIST = FACTOR / "Goal接手推进_2026-12-03"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
GC = HIST / "month61_gc_execution_v1"
FRESH = HIST / "month61_fresh571_parallel_v1"
LEGACY = HIST / "month61_remaining_native"
SCOPE, BUCKET, YEAR = "month61.29.2012", 29, 2012
OUT = LEGACY / "runs" / SCOPE
ATTEMPT = LEGACY / "native_state/attempts" / SCOPE / "compute-001"
CONTROL = FACTOR / "中控/新中控接手_2026-12-01"
BOOKS = ("阶段进度百分比_当前.json", "验收记录.jsonl", "自动财报162阶段验收索引_v1.json")
QUEUE = MONTHLY / "daily_month_next_after_wave27_preview/QUEUE_SCAN.json"
QUEUE_SHA = "f8435ad3c464e5998fef965c364e8b0c124b9dd9a842b3fcca34dca7633a2a6c"
SOURCE54 = MONTHLY / "checkpoint_recovery_54_2019"
SOURCE41 = MONTHLY / "checkpoint_recovery_41_2012"
PINS = {
    SOURCE54/"audit.py": "ec8534f5fbfa2ac3c7ce9f743c5cf0dc27762a044eed44deb5681f3768c0c40c",
    SOURCE54/"check_mixed.py": "65ff6e6e22da6d114bd57db2f135bcc912b9b9fb64b5d5dbe95e52e1306205a3",
    SOURCE54/"compute.py": "55704f71d257334ebbb18ca0ffb83e35d55fcfc630ef8258db53cf34b48c957e",
    SOURCE41/"audit.py": "41e239fdda213edcc3fad2e3145b8b90d28f41448062882b314fe371cab07f53",
    GC/"run.py": "2a9b738146fceb23a625af4d1e3f28f31b473c5b08620e37b7908bb03bc8961d",
}
OLD_KEYS, NEW_KEYS, FULL_KEYS, SAMPLES = 3660, 19764, 23424, 1464


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def load(path, name, rebind=None, edits=None):
    src = path.read_bytes()
    need(path.resolve() == path and sha256(src).hexdigest() == PINS[path], "ORIGINAL_RECOVERY_SOURCE_PIN_DRIFT")
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    body = src.decode()
    for before,after in (edits or {}).items():
        need(body.count(before) == 1, "ORIGINAL_RECOVERY_BINDING_SITE_DRIFT:" + before)
        body = body.replace(before,after)
    exec(compile(body,str(path),"exec"),vars(module))
    vars(module).update(rebind or {})
    return module


R = load(SOURCE54/"audit.py", "audit", {"HERE": HERE, "SID": SCOPE, "BUCKET": BUCKET, "YEAR": YEAR,
    "OUT": OUT, "ATTEMPT": ATTEMPT, "OLD_KEYS": OLD_KEYS,"NEW_KEYS": NEW_KEYS,"FULL_KEYS": FULL_KEYS,
    "SAMPLES": SAMPLES}, {'"marketwide_monthly_classes_for_2019"':'"marketwide_monthly_classes_for_2012"'})
MIXED = load(SOURCE54/"check_mixed.py","_original_frozen_two_owner_inventory")
R.HERE = HERE
PREFIX = load(SOURCE41/"audit.py", "_original_frozen_B_retained_prefix", {
    "HERE": HERE, "SID": SCOPE, "OUT": OUT, "ATTEMPT": ATTEMPT,
}, {'len(prefix) == 21716 and len(expected) == 1464':
    'len(prefix) == 3660 and len(expected) == 1464'})


def offline(event,args):
    if event.startswith("socket.") or event in {"fcntl.flock","fcntl.lockf","sqlite3.connect"}:
        raise PermissionError("PRODUCTION_LOCK_SQLITE_AND_NETWORK_FORBIDDEN")
    if event == "open" and not isinstance(args[0],int):
        need(Path(os.fsdecode(args[0])).suffix != ".lock", "NO_LOCK_FILE_OPEN")
    R.audit(event,args)


def holders(path):
    if not path.is_file():
        return []
    actual = subprocess.run(["/usr/sbin/lsof","-nP","-Fp",str(path)],capture_output=True,text=True,
                            check=False,timeout=8)
    pids = sorted({int(row[1:]) for row in actual.stdout.splitlines() if row.startswith("p")})
    need(actual.returncode in (0,1) and not actual.stderr.strip() and bool(pids)==(actual.returncode==0),
         "ORIGINAL_LEASE_DESCRIPTOR_STATUS_UNKNOWN:" + str(path))
    return pids


def archive():
    scan_ref=R.pin(QUEUE)
    need(scan_ref["sha256"]==QUEUE_SHA,"READONLY_19_RETAINED_SCAN_PIN_CHANGED")
    rows=R.checked(scan_ref)["monthly"]["retained"]["other_retained_partial_controls"]
    manifest=R.doc(GC/"NODE_MANIFEST.json")
    order={job["scope"]:i for i,job in enumerate(manifest["jobs"],1)}
    ranks=sorted(rows,key=lambda r:order[r["scope"]])
    need(len(ranks)==19 and ranks[0]["scope"]==SCOPE and order[SCOPE]==104,
         "FIRST_ACTUAL_ORIGINAL_ARCHIVE_SCOPE_CHANGED")
    return scan_ref,ranks[0], order[SCOPE]


def ownership(gc, node):
    plan=R.doc(FRESH/"PLAN.json")
    lane=next(l for l in plan["lanes"] if BUCKET in l["buckets"])
    lane_id=lane["id"]
    result=FRESH/"lane_results"/f"{lane_id}.json"
    claim,=(row for row in R.doc(result) if row["bucket"]==BUCKET)
    stopped=R.checked(claim["receipt"])
    old=R.doc(ATTEMPT/"exit.json")
    launch=R.checked(old["proofs"]["worker_launched"])
    adapter=R.checked(old["proofs"]["adapter_launched"])
    complete=R.checked(old["proofs"]["worker_completed"])
    start=R.doc(OUT/"producer_attempts/001/started.json")
    previous=R.doc(GC/"native_runs"/SCOPE/"TERMINAL_FAILED.json")
    stamp=(old["supervisor_pgid"],old["supervisor_start_identity"])
    adapter_stamp=(old["supervisor_pgid"],old["adapter_start_identity"])
    original_paths=(FRESH/"bucket_leases/bucket_29.lock",GC/"scope_leases"/f"{SCOPE}.lock",OUT/"run.lock")
    probes={str(p):holders(p) for p in original_paths}
    paused=[]
    for d in sorted(FRESH.glob("ROOT_lane*.log")):
        last=d.read_text().splitlines()[-1]
        match=re.search(r'(month61\.\d\d\.\d{4})/', last)
        need(match is not None,"UNKNOWN_CURRENT_ORIGINAL_LAST_SCOPE")
        paused.append(match[1])
    need(SCOPE not in paused and all(not v for v in probes.values())
         and gc.process_identity(old["supervisor_pid"])!=stamp and gc.process_identity(old["adapter_pid"])!=adapter_stamp
         and stopped["status"]=="PARTIAL_STOPPED_FOR_REVIEW" and SCOPE in stopped["failed"]
         and previous["scope"]==SCOPE and previous["status"]=="SCOPE_NATIVE_FAILURE_PRESERVED_NO_RETRY"
         and (old["native_exit"],old["supervisor_exit"],old["reason"])==(-15,143,"WORKER_GROUP_RSS_CAP")
         and old["claim_token"]==launch["claim_token"]==adapter["claim_token"]==complete["claim_token"]
         and old["supervisor_pid"]==launch["pid"]==start["group"] and old["adapter_pid"]==start["pid"]==adapter["adapter_pid"],
         "ORIGINAL_WRITER_ROUTE_STILL_ACTIVE_OR_FAILURE_CHAIN_DRIFT")
    refusal=R.switched_failure(lambda:gc.scope_front(SCOPE,node),"UNOWNED_OR_FAILED_TARGET_ATTEMPT_PRESERVED")
    return {"former_lane":lane_id,"genuine_bucket_terminal":claim["receipt"],"lane_results":R.pin(result),
            "real_original_A_exit":R.pin(ATTEMPT/"exit.json"),"real_original_A_verdict":old,
            "original_gc_failure":R.pin(GC/"native_runs"/SCOPE/"TERMINAL_FAILED.json"),
            "currently_paused_other_scopes_not_used":paused,"old_output_and_bucket_scope_lease_openers":probes,
            "prior_worker_and_adapter_identity_absent":True,"original_gc_refusal":refusal,
            "fresh571_ordinal":next(i for i,r in enumerate(plan["jobs"],1) if r["scope"]==SCOPE)}


def annual_inputs(case):
    original = R.load_originals(case)
    annual, controls, _, node, logical, policy, choose, job, plan, prepared, provenance = original
    old_scope=R.checked(case["scope_ref"])
    expected=R.checked(choose["expected_ready"])
    summary=expected["years"][str(YEAR)]
    need(old_scope["task_identity"]==logical["identity"] and old_scope["adoption"]==logical["execution_scope"]
         and old_scope["prepared"]==prepared and old_scope["expectation"]==choose["expected_ready"]
         and old_scope["axis"]==summary["full_key_sha256"]==plan["exact_scope"]["canonical_keys_sha256"]
         and (summary["full_keys"],summary["sample_keys"])==(FULL_KEYS,SAMPLES),
         "FROZEN_OLD_A_AND_ORIGINAL_B_SCOPE_CHANGED")
    return original,summary


def retained(case, original):
    _, controls, _, _, _, policy, _, _, plan, _, _=original
    declarations={ref["path"]:ref for p in case["parts"].values() for c in [R.checked(p)]
                  for ref in (*c["files"].values(),*c["coordinate_pins"])}
    commits,members,_=MIXED.inventory(OUT,case["parts"],declarations.values())
    case["wire_verified_files"]=[ref for path,ref in members.items() if path.suffix==".parquet"]
    launcher=Path(policy["code"]["launcher"]["path"])
    codec_root=launcher.parent.parent/"A_月度61无损存储校准_v71"
    codec=controls.module("_next_retained_original_wire_codec",codec_root/"codec.py",
                          "27b813f19f62cf3bf50e87cf83500169f06b4a00aada2d533a6b7aff6e9b7fe1")
    geometry=R.pin(codec_root/"pilot_v1/format_contract.json")
    need(geometry["sha256"]=="1fda692c86ed72441966f09637c9e0f7bed0001bad634ba4918e7b0252031d64",
         "EXACT_CODEC_GEOMETRY_DRIFT")
    guard_ref=policy["code"]["guard"]
    verifier_module=controls.module("_next_retained_A92",Path(guard_ref["path"]),guard_ref)
    identity,={c["identity"] for c in commits.values()}
    versions=[policy["code"][k]["sha256"] for k in ("guard","launcher","runtime")]
    verify=verifier_module.CommitVerifier(codec,R.checked(geometry),*versions,"REAL",identity,R.peak,R.CAP,[])
    parts={f"{phase}_{row['sequence']:02}":(phase,group["periods"],row)
           for phase,group in plan["phase_keys"].items() for row in group["microbatches"]}
    tags=tuple(sorted(commits))
    need(tags==("H1_01","H1_02") and tags==tuple(sorted(parts)[:len(tags)])
         and set(tags)=={p.name for p in (OUT/"baseline").iterdir()},"EXACT_TWO_REAL_RETAINED_PARTS_REQUIRED")
    log = {row["part"]:row for line in (ATTEMPT/"worker.log").read_text().splitlines()
           if line.startswith("{") and (row:=json.loads(line)).get("stage")=="A80_MICROBATCH_COMMITTED"}
    states=Counter()
    for tag in tags:
        phase,_,part=parts[tag]
        result=verify.verify(OUT/"baseline"/tag,phase,part)
        need(result==commits[tag] and (log[tag]["keys"],log[tag]["scope"])==(result["keys"],identity),
             "A92_WIRE_OR_ACTUAL_ORIGINAL_WORKER_LOG_DRIFT")
        states.update(result["states"])
    need(sum(states.values())==OLD_KEYS and set(verify.paths)==set(declarations),"A92_PREFIX_MEMBER_READSET_MISMATCH")
    return {"states":dict(states),"body_files":len(verify.paths),"actual_wire_bytes":verify.owned_bytes},parts,identity,commits,versions


def approved_next_blocks(original, parts, commits):
    _, controls, _, _, _, policy, _, _, plan, prepared, provenance=original
    wave=controls.module("_next_retained_A92_interface",Path(policy["code"]["wave"]["path"]),policy["code"]["wave"])
    _, adapter, _=wave.components()
    _, runner=adapter.common()
    index=R.checked(provenance["a97_readset"])
    schedule=R.checked(index["input_index"])
    base=index["base_readset"]
    approved={tuple(frame) for frame in base["production_union_frames"]}
    refs={r["path"]:r for r in base["parts"]}
    position={r["path"]:i for i,r in enumerate(base["parts"])}
    caps=runner.native_endpoints(plan["exact_scope"])
    missing={}
    for tag,(half,periods,block) in sorted(parts.items()):
        if tag in commits:
            continue
        windows=[]
        for security in block["native_ids"]:
            cap=caps[security]
            need(cap<=base["production_native_caps"][str(security)],"SCOPE_ANNUAL_READ_CAP_DRIFT")
            for row in schedule["observations"].get(str(security),{}).get("windows",()):
                if row["day_start"]>cap:
                    continue
                path=row["path"]
                frozen=(security,position[path],row["cache_row_group"],row["rows"],row["day_start"],row["day_end"],row["hash"])
                need(frozen in approved and refs[path]["sha256"]==row["part_sha256"],"A97_GROUP_OUTSIDE_FROZEN_READSET")
                windows.append({"path":path,"cache_rg":row["cache_row_group"],"native":security,"sha256":row["hash"],
                                "last_day_cap":cap,"read_before_request":False})
        need(bool(windows),"NO_AUTHORIZED_PREPARED_GROUP_FOR_MISSING_BLOCK")
        missing[tag]={"native_ids":block["native_ids"],"keys":block["keys"],
                      "expected_key_sha256":block["expected_canonical_key_sha256"],"windows":windows}
    need(len(missing)==12 and sum(p["keys"] for p in missing.values())==NEW_KEYS,"EXACT_MISSING_12_BLOCKS")
    return runner,missing


def main():
    scan, row, ordinal=archive()
    original_books={key:R.pin(CONTROL/key) for key in BOOKS}
    events=[json.loads(line) for line in (CONTROL/BOOKS[1]).read_bytes().splitlines()]
    need(not any(SCOPE in event.get("slots",[]) or event.get("task_id")==SCOPE for event in events),
         "EXACT_SCOPE_ALREADY_FORMAL")
    sys.path.insert(0,str(GC))
    gc=load(GC/"run.py","_original_GC_native_front")
    node, logical=gc.job(SCOPE)
    owner=ownership(gc,node)
    bt=R.doc(OUT/"compute_binding.json")
    complete=R.checked(R.checked(bt["prepared_manifest"])["input_complete"])
    index,=[p for p in complete["controls"] if Path(p["path"]).name=="native_index.json"]
    plan,=row["plans"]
    case={"old_node":node["runtime_binding"]["original_node"],"scope_ref":R.pin(OUT/"scope.json"),
          "plan":plan,"prep_index":index,"native_attempt_stamp":R.pin(OUT/"producer_attempts/001/started.json"),
          "parts":{tag:p["commit"] for tag,p in row["matched_parts"].items()}}
    original, b_ready=annual_inputs(case)
    ready=R.checked(original[6]["expected_ready"])
    for ref in ready["files"]:
        R.ALLOW_BODY.add(Path(ref["path"]))
    relocation=retained(case,original)
    PREFIX.ALLOW_BODY=R.ALLOW_BODY
    result=PREFIX.compare_prefix(case,original,relocation)
    need(result["status"]=="PASS_RETAINED_PREFIX_B_COMPARISON_ONLY" and
         result["expected_annual_samples"]==SAMPLES and result["structural_keys_read"]==OLD_KEYS,
         "B_FIXED_SAMPLE_OR_STRUCTURE_RETAINED_PREFIX_DISCREPANCY")
    policy=original[5]
    controls=original[1]
    check_ref=policy["code"]["checkpoint"]
    check=controls.module("_next_retained_original_terminal_guard",Path(check_ref["path"]),check_ref)
    stamp=R.checked(case["native_attempt_stamp"])
    args={"directory":ATTEMPT.with_name("compute-002")}
    good=check.prior_native(args,stamp)
    refuse=R.switched_failure(lambda:check.prior_native(args,stamp,for_check=True),"FINAL_ADAPTER_ATTEMPT_NOT_SUCCESSFUL")
    runner,missing=approved_next_blocks(original,relocation[1],relocation[3])
    first_tag=next(iter(missing))
    templ=load(SOURCE54/"compute.py","_next_retained_original_A92_one_block_candidate")
    R.HERE=HERE
    templ.TAGS=(first_tag,)
    label = sys.argv[1] if len(sys.argv) == 2 else "private_dispatch"
    need(re.fullmatch("[A-Za-z0-9_-]{1,48}",label) is not None,"NEW_PRIVATE_LABEL_REQUIRED")
    work=HERE/label
    work.mkdir()
    a92,dispatch=templ.candidate_dispatch(runner,policy["code"]["launcher"],relocation[2],work)
    need(callable(a92) and all(R.pin(Path(p["path"]))==p for p in [
         *case["parts"].values(),*case["wire_verified_files"],*original_books.values()]),
         "ORIGINAL_BODY_OR_FORMAL_SNAPSHOT_CHANGED")
    output={"status":"EXACT_RETAINED_29_2012_A92_AND_B_PREFIX_VERIFIED_PRIVATE_ONLY","scope":SCOPE,
            "frozen_scan":scan,"original_gc_ordinal":ordinal,"ownership":owner,"case":case,
            "formal_books_readback":original_books,"original_frozen_B":b_ready,"original_B_ready":original[6]["expected_ready"],
            "original_A92":relocation[0],"original_output_calculation_identity":relocation[2],"prefix_B":result,
            "prior_native_proof":good,"original_full_B_first_attempt_refusal":refuse,"original_provenance":original[-1],
            "missing_parts":missing,"first_missing_block":first_tag,"first_block_dispatch_candidate":dispatch,
            "new_native_calculations":0,"raw_price_body_opens":0,"prepared_price_body_opens":0,
            "readonly_binary_opens":dict(R.READ_BODY),"production_lock_opened":False,"formal_written":False}
    print(json.dumps(output,ensure_ascii=False,indent=2))


if __name__=="__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv) in (1,2)
    sys.addaudithook(offline)
    main()
