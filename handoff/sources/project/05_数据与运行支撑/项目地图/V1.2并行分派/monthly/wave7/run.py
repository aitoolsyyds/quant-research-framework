"""Prepare or resume one authorized MONTH61 year on the real shared production flock."""
import ast
from contextlib import contextmanager
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from zoneinfo import ZoneInfo

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/"wave2"))
from resume_monthly import (FACTORS, GC, HIST, LANE, LEGACY, LOCK, NATIVE, PIPE, ROOT, checked,
                            doc, historical_paths, module, need, ownership, pin, prepare, reconcile, save)
from finalize import exit_readback
import entry
sys.path.insert(0,str(PIPE/"scheduler_v2"))
from contracts import digest

SCOPE="month61.34.2024"
BUCKET,YEAR=34,2024
RUN=HERE/SCOPE
OUT=RUN/"runs"/SCOPE
STATE=RUN/"native_state"
ATTEMPTS=STATE/"attempts"/SCOPE
NODE=RUN/f"{SCOPE}.native_plan.json"
READSET=RUN/"YEAR_READSET.json"
INVENTORY=PIPE/"month61_autonomous_v1/inventory_v2.json"
OLD_BUCKET_LOCK=LANE/"bucket_leases/bucket_34.lock"


def now():
    return datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()


def note(event,**detail):
    row={"at":now(),"event":event,"scope":SCOPE}|detail
    with (HERE/"ACTIVITY.jsonl").open("a") as f:
        f.write(json.dumps(row,ensure_ascii=False)+"\n")
    print(json.dumps(row,ensure_ascii=False),flush=True)


def lock_status():
    with LOCK.open("rb") as shared:
        identity=os.fstat(shared.fileno())
        try:
            fcntl.flock(shared,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            held=True
        else:
            held=False
    lsof=subprocess.run(["lsof","-t",str(LOCK)],capture_output=True,text=True)
    pids=[p for p in lsof.stdout.splitlines() if p.isdecimal()]
    listing=subprocess.run(["ps","-ww","-o","pid,ppid,stat,command","-p",",".join(pids)],
                           capture_output=True,text=True).stdout.splitlines()[1:] if pids else []
    return {"acquisition_denied":held,"device":identity.st_dev,"inode":identity.st_ino,
            "observed_open_pids":pids,"processes":[line.strip() for line in listing]}


@contextmanager
def exclusive(path):
    with path.open("rb") as f:
        fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield f


def identify():
    row,live=reconcile(SCOPE,doc(INVENTORY))
    owner=ownership(SCOPE)
    ready_paths=subprocess.check_output(["rg","--files","--hidden",str(FACTORS),"-g","RESULT_READY.json"],text=True).splitlines()
    old=[p for p in ready_paths if SCOPE in p or "job_34_2024" in p]
    need(not old and not any(p.exists() for p in historical_paths(SCOPE)),"Existing old product or attempt owns this scope")
    return row,live,owner | {"historical_complete_markers_found":old,"all_ready_markers_examined":len(ready_paths)}


def exact_readset(node,row):
    policy=doc(checked(node["execution_scope"]))
    choices=policy["annual"][SCOPE]
    source=doc(checked(row["source_readset"]))
    index=doc(checked(source["input_index"]))
    base=source["base_readset"]
    schedule=doc(checked(doc(checked(policy["inventory"]))["a97_schedule"]))
    bucket,=(r for r in schedule["buckets"] if r["bucket"]==BUCKET)
    year,=(r for r in bucket["year_jobs"] if r["year"]==YEAR)
    runner,plan,prepared,_,independent=entry.bound_inputs(RUN,node)
    b=doc(checked(choices["expected_ready"]))
    frozen=b["years"][str(YEAR)]
    need((year["expected_keys"],year["expected_key_sha256"],year["overlay_keys"])==
         (row["keys"],row["full_key_sha256"],0)
         and frozen["sample_keys_sha256"]==row["source_expectation_keys_sha256"]
         and frozen["sample_keys"]==row["source_expectation_keys"]==1464
         and prepared==source["base_input_manifest"]
         and year["base_encoded_plus_decoded_upper_bytes"]<=256*(1<<20),"Frozen annual input authorization differs")
    exact=plan["exact_scope"]
    months={m:clock["observation_endpoint"] for m,clock in exact["scheduled_clocks"].items()}
    native_ids={int(n) for n in exact["native_ids"]}
    # The exact annual runner supplies precise native/month coordinates through the frozen plan.
    frame_ends={}
    for month,members in exact["membership"].items():
        for native in members:
            ns=int(native)
            frame_ends[ns]=max(frame_ends.get(ns,""),months[month])
    need(set(frame_ends)==native_ids,"Annual per-native date scope differs")
    scope_frames=[]
    paths={a["path"]:a for a in base["parts"]}
    part_position={ref["path"]:i for i,ref in enumerate(base["parts"])}
    all_frames={tuple(frame) for frame in base["production_union_frames"]}
    for n,cap in sorted(frame_ends.items()):
        need(cap<=base["production_native_caps"][str(n)],"Annual date outside original production scope")
        for r in index["observations"].get(str(n),{"windows":[]})["windows"]:
            if r["day_start"]<=cap:
                key=(n,part_position[r["path"]],r["cache_row_group"],r["rows"],r["day_start"],r["day_end"],r["hash"])
                need(key in all_frames,"Annual row-group hash not in original allowed frames")
                scope_frames.append(list(key))
    parts=[paths[x] for x in sorted({base["parts"][f[1]]["path"] for f in scope_frames})]
    refs=list(base["public_reference_pins"].values())
    b_payloads=[r for r in b["files"] if Path(r["path"]).suffix in {".zip",".gz",".parquet"}]
    need(parts and b_payloads and len(refs)==3,"Frozen production or B payload inventory missing")
    for ref in parts+refs+b_payloads:
        checked(ref)
    return {
        "scope":SCOPE,"exact_annual_row":year,"A97_scope":row["source_readset"],"prepared_input_manifest":prepared,
        "frozen_B_expected":choices["expected_ready"],"frozen_B_states":frozen,"native_date_caps":frame_ends,
        "prepared_payloads":parts,"prepared_frames":scope_frames,"public_references":refs,"B_payloads":b_payloads,
        "expected_parts":{f'{phase}_{part["sequence"]:02d}':{"keys":part["keys"],"sha256":part["expected_canonical_key_sha256"]}
                          for phase,lane in plan["phase_keys"].items() for part in lane["microbatches"]},
        "original_quote_ok":False,"all_keys_independent_arithmetic":False,"effects":False,
    }


def preflight():
    row,live,owner=identify()
    ref,expected,proof=prepare(RUN,SCOPE,owner,persist=False)
    need(row==expected,"Historical and current frozen inventory mismatch")
    RUN.mkdir(exist_ok=True)
    readset=exact_readset(ref,row)
    readset["native_date_caps"]={str(k):v for k,v in readset["native_date_caps"].items()}
    if READSET.exists():
        need(doc(READSET)==readset,"Existing exact readset differs")
    else:
        save(READSET,readset)
    adapter=HERE/"entry.py"
    commands={
        "command":ref["task"]["command"][:3]+[str(adapter),str(RUN),"compute",SCOPE],
        "check_command":ref["task"]["check_command"][:3]+[str(adapter),str(RUN),"check",SCOPE],
    }
    task=ref["task"] | commands
    binding=ref["isolated_binding"] | {"task":task,"adapter":pin(adapter),"year_readset":pin(READSET)}
    node=ref | {"task":task,"isolated_binding":binding,"identity":digest(binding)}
    if NODE.exists():
        need(doc(NODE)==node,"Saved native task differs from current frozen binding")
    else:
        save(NODE,node)
    if not (RUN/"SELECTION.json").exists():
        save(RUN/"SELECTION.json",proof | {"baseline":live,"prepared_payload_count":len(readset["prepared_payloads"]),
             "prepared_frame_count":len(readset["prepared_frames"]),"year_readset":pin(READSET),
             "node":pin(NODE),"shared_lock_observed":lock_status(),"existing_complete_or_partial_blocks":0})
    note("PREFLIGHT_PASS",node=pin(NODE),readset=pin(READSET),
         prepared_payload_count=len(readset["prepared_payloads"]),prepared_frame_count=len(readset["prepared_frames"]))


def verify_retained(readset,ready=None):
    seen={}
    if not (OUT/"baseline").is_dir():
        return seen
    for path in sorted((OUT/"baseline").iterdir()):
        commit=path/"commit.json"
        if not commit.is_file():
            continue
        row=doc(commit)
        expected=readset["expected_parts"][path.name]
        need(row["part"]==path.name and row["keys"]==expected["keys"] and row["key_sha256"]==expected["sha256"],
             "Partial checkpoint commit structure or key hash differs")
        for ref in list(row["files"].values())+row["coordinate_pins"]:
            checked(ref)
        seen[path.name]=pin(commit)
    if ready is not None:
        need(seen.keys()==readset["expected_parts"].keys()
             and set(r["path"] for r in ready["commits"])==set(r["path"] for r in seen.values()),
             "Complete live commits differ from frozen phase plan")
        for ref in ready["commits"]:
            checked(ref)
    return seen


def native_attempts(phase):
    rows=sorted(ATTEMPTS.glob(f"{phase}-*"))
    need(all((p/"exit.json").is_file() for p in rows),"Private attempt unsettled; read terminal before retry")
    return rows


def native_phase(node,phase,index,mode,shared):
    native=module("_wave7_native_supervisor",NATIVE)
    native.ID,native.HERE,native.ATTEMPT=SCOPE,RUN/rf"{phase}-{index:03d}-control",index
    native.HERE.mkdir()
    if mode=="checkpoint":
        source=NATIVE.read_text()
        fn,=(x for x in ast.parse(source).body if isinstance(x,ast.FunctionDef) and x.name=="phase")
        handler=ast.get_source_segment(source,fn)
        need(handler.count('"fresh"')==2,"Original native checkpoint projection drift")
        exec(compile(handler.replace('"fresh"','"checkpoint"'),str(NATIVE),"exec"),vars(native))
    earlier=native_attempts(phase)
    remaining=node["task"]["timeout_seconds"]-sum(doc(p/"exit.json")["wall_seconds"] for p in earlier)
    need(remaining>0,"Whole phase native time budget exhausted")
    raw_spawn=native.spawn
    def bounded_spawn(*args,**kwargs):
        w=raw_spawn(*args,**kwargs)
        w.deadline=min(w.deadline,time.monotonic()+remaining)
        return w
    native.spawn=bounded_spawn
    for sig in (signal.SIGTERM,signal.SIGINT,signal.SIGHUP):
        signal.signal(sig,native.stop)
    path=native.phase(STATE,node,phase,shared.fileno())
    if phase=="check":
        native.checked_receipt(path,node)


def verify():
    node,readset=doc(NODE),doc(READSET)
    ready_path,=(OUT/"producer_attempts").glob("*/RESULT_READY.json")
    ready=doc(ready_path)
    idx=int(ready_path.parent.name)
    c=ATTEMPTS/f"compute-{idx:03d}"/"exit.json"
    check_path,=(p for p in ATTEMPTS.glob("check-*/receipt.json")
                 if doc(p.with_name("exit.json"))["native_exit"]==0)
    product=exit_readback(c,node,"command")
    b_control=exit_readback(check_path.with_name("exit.json"),node,"check_command")
    need((doc(c)["attempt"],doc(c)["mode"])==(idx,doc(check_path.with_name("exit.json"))["mode"])
         and ready["task_identity"]==node["identity"],"Compute/check mode or dynamic index changed")
    receipts=doc(check_path)
    comp=check_path.parent/"independent_comparison/result.json"
    outcome=doc(comp)
    b=outcome["years"][str(YEAR)]
    exp=readset["frozen_B_states"]
    for ref in receipts["observed"]["pins"]+receipts["artifacts"]:
        checked(ref)
    parts=verify_retained(readset,ready)
    life=ready_path.with_name("LIFECYCLE_BOUNDARY_EVENTS.json")
    lifecycle=doc(life)
    io=ready["input_io"]
    need(sum(io["counts"].get(k,0) for k in ("new_keys","skipped_existing_keys"))==b["full_keys"]==exp["full_keys"]
         and io["original_quote_opens"]==0 and io["pid"]==product["adapter_pid"]
         and lifecycle["math_changed"] is False and len(lifecycle["events"])==io["counts"]["engine_native_calls"]
         and all(v["completed"] for v in lifecycle["events"]),"Native production scope or lifecycle drift")
    need(b["sample_keys"]==exp["sample_keys"] and b["sample_states"]==exp["states"]
         and b["differences"]=={"structure":0,"sample":0}
         and receipts["scope"]["full_key_sha256"]==exp["full_key_sha256"]
         and receipts["scope"]["sample_key_sha256"]==exp["sample_keys_sha256"]
         and (receipts["comparison"]["abs"],receipts["comparison"]["rel"])==(1e-12,1e-10)
         and not any(outcome[k] for k in ("raw_market_opens","A73_quote_payload_opens","not_released_results_opened","labels_or_effects")),
         "B independently computed proof differs")
    for real in (pin(ready_path),product["receipt"]):
        need(real in receipts["observed"]["pins"]+receipts["artifacts"],"Missing native producer binding in check receipt")
    v={"scope":SCOPE,"status":"PASS","native_compute":product,"native_B":b_control,"B_summary":b,
       "B_receipt":pin(check_path),"B_report":pin(comp),"year_readset":pin(READSET),"ready":pin(ready_path),
       "parts":parts,"lifecycle":pin(life),"retained_keys":io["counts"].get("skipped_existing_keys",0),
       "new_keys":io["counts"]["new_keys"],"full_key_sha256":exp["full_key_sha256"],
       "sample_key_sha256":exp["sample_keys_sha256"],"all_keys_independent_arithmetic":False,
       "formal_write":False}
    path=RUN/"VERIFIED.json"
    if path.exists():
        need(v==doc(path),"Completed verification does not regenerate")
    else:
        save(path,v)
    note("VERIFIED",output=pin(path))


def run(wait_seconds):
    if (RUN/"VERIFIED.json").exists():
        verify()
        return
    with exclusive(OLD_BUCKET_LOCK), LOCK.open("rb") as shared:
        deadline=time.monotonic()+wait_seconds
        while True:
            try:
                fcntl.flock(shared,fcntl.LOCK_EX|fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic()>=deadline:
                    note("SHARED_HEAVY_LOCK_BUSY",**lock_status())
                    sys.exit(75)
                time.sleep(min(5,max(.01,deadline-time.monotonic())))
        st=os.fstat(shared.fileno())
        need((st.st_dev,st.st_ino)==(LOCK.stat().st_dev,LOCK.stat().st_ino),"Shared lock inode changed")
        note("SHARED_HEAVY_LOCK_ACQUIRED",pid=os.getpid(),device=st.st_dev,inode=st.st_ino)
        identify()
        node=doc(NODE)
        for ref in node["isolated_binding"].values():
            if isinstance(ref,dict) and "path" in ref:
                checked(ref)
        need(digest(node["isolated_binding"])==node["identity"],"Private node identity differs")
        (RUN/"scratch").mkdir(exist_ok=True)
        os.environ["TMPDIR"]=str(RUN/"scratch")
        ready=list((OUT/"producer_attempts").glob("*/RESULT_READY.json"))
        if not ready:
            prior=native_attempts("compute")
            need(len(prior)<2,"Native compute retry cap reached")
            retained=verify_retained(doc(READSET))
            note("COMPUTE_START",retained_parts=list(retained),mode="checkpoint" if OUT.exists() else "fresh")
            native_phase(node,"compute",len(prior)+1,"checkpoint" if OUT.exists() else "fresh",shared)
            ready=list((OUT/"producer_attempts").glob("*/RESULT_READY.json"))
        complete,=ready
        actual=doc(ATTEMPTS/f"compute-{int(complete.parent.name):03d}"/"exit.json")
        need(actual["native_exit"]==0 and actual["supervisor_exit"]==0,"Complete marker has no real compute success")
        verify_retained(doc(READSET),doc(complete))
        note("COMPUTE_READY",ready=pin(complete))
        prior=native_attempts("check")
        successful=[p for p in prior if (p/"receipt.json").is_file() and doc(p/"exit.json")["native_exit"]==0]
        if not successful:
            need(len(prior)<2,"Native B retry cap reached")
            native_phase(node,"check",len(prior)+1,actual["mode"],shared)
        verify()


if __name__=="__main__":
    action,*options=sys.argv[1:]
    if action=="preflight":
        preflight()
    elif action=="check-lock":
        note("SHARED_LOCK_PROBE",**lock_status())
    elif action=="run":
        run(int(options[0]) if options else 0)
    elif action=="verify":
        verify()
    else:
        raise SystemExit("Use preflight, check-lock, run [wait seconds] or verify")
