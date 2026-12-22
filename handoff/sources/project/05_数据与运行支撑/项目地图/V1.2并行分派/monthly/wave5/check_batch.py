"""Run the original B comparison against two retained monthly products."""
import ast
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/"wave3"))
from check_retained import GC,HIST,LEGACY,LOCK,NATIVE,PIPE,ROOT,checked,doc,module,need,pin,reconcile,save
from finalize import exit_readback
from isolated_entry import install_write_boundary

PROFILES = {
    "month61.38.2025": (1,1,2,"fresh"),
    "month61.31.2014": (12,12,13,"checkpoint"),
}
ORDER = tuple(PROFILES)
SEGMENTS = HIST/"month61_31_2014_microbatch_process_v1"
INVENTORY = PIPE/"month61_autonomous_v1/inventory_v2.json"
ORIGINAL = LEGACY/"entry.py"
sys.path.insert(0,str(PIPE/"scheduler_v2"))
from contracts import digest
from processes import process_identity


class Scope:
    def __init__(self, value):
        self.id = value
        self.compute, self.prior_check, self.check, self.mode = PROFILES[value]
        self.bucket, self.year = map(int,value.split(".")[1:])
        self.local = HERE/value
        self.output = LEGACY/"runs"/value
        self.old_attempts = LEGACY/"native_state/attempts"/value
        self.prior = self.old_attempts/f"check-{self.prior_check:03d}"
        self.compute_receipt = self.old_attempts/f"compute-{self.compute:03d}"/"exit.json"
        self.ready = self.output/"producer_attempts"/f"{self.compute:03d}"/"RESULT_READY.json"
        self.state = self.local/"state"
        self.receipts = self.state/"attempts"/value/f"check-{self.check:03d}"
        self.b_home = HIST/"month61_remaining_preparation"/f"bucket_{self.bucket:02d}"


def inventory_scan():
    initial, baseline = reconcile(ORDER[0],doc(INVENTORY))
    accepted = set(baseline["accepted_scopes"])
    paths = subprocess.check_output(
        ["rg","--files","--hidden",str(HIST.parent),"-g","RESULT_READY.json"],text=True
    ).splitlines()
    found = {}
    for path in paths:
        m = re.search(r"(?:(?:month61\.)|(?:job_))(\d\d)[._](20\d\d)",path)
        if m:
            key = "month61." + ".".join(m.groups())
            if key not in accepted:
                found.setdefault(key,[]).append(path)
    need(set(found)==set(ORDER) and all(found[key]==[str(Scope(key).ready)] for key in ORDER),
         "Candidate ready marker set changed")
    found_proof={k:[pin(Path(p)) for p in rows] for k,rows in found.items()}
    save(HERE/"INVENTORY_SCAN.json",{
        "official_axis":baseline["axis"],"matched_ready_files":len(paths),"unposted_ready":found_proof,
        "selected_scopes":list(ORDER),"formal_event_file":baseline["events"],
        "selection_boundary":"Historical RESULT_READY markers under the factor workspace; spot-validated separately.",
    })


def stopped(s):
    p = s.prior/"adapter_launched.json"
    ad = doc(p)
    need(not (s.prior/"exit.json").exists() and not (s.prior/"receipt.json").exists(),"Old comparison settled concurrently")
    listing = subprocess.check_output(
        ["ps","-ww","-p",f'{ad["pid"]},{ad["adapter_pid"]}',"-o","pid,ppid,pgid,stat,command"],text=True
    ).splitlines()[1:]
    table = {int(row.split()[0]):row.strip() for row in listing}
    w = table[ad["pid"]]
    need(w.split()[3].startswith("T") and s.id in w and process_identity(ad["pid"])==(ad["pgid"],ad["start_identity"]),
         "Historical checker is not stopped or has changed identity")
    child = table.get(ad["adapter_pid"])
    if child is not None:
        fields = child.split(maxsplit=4)
        need(int(fields[1])==ad["pid"] and int(fields[2])==ad["pgid"],"Wrong historical adapter process group")
        state = fields[3][0]
        need(state=="Z" or (state=="T" and process_identity(ad["adapter_pid"])==
                            (ad["pgid"],ad["adapter_start_identity"])), "Historical adapter became active")
    return {"old_check":str(s.prior),"old_check_adapter_launch":pin(p),"states":table,"old_exit_observed":False}


def retained(s, row):
    entry = pin(ORIGINAL)
    native_plan = LEGACY/f"{s.id}.native_plan.json"
    old = doc(native_plan)
    if s.mode=="checkpoint":
        sys.path.insert(0,str(SEGMENTS))
        controller = module("_frozen_31_2014_segment_controller",SEGMENTS/"run.py")
        settings = controller.metadata()
        segments = [controller.verify_segment(r["index"]) for r in settings["segments"]]
        budget = controller.load(SEGMENTS/"micro_budget.py","_frozen_31_2014_budget").account(s.compute+1)
        final_node, original = controller.job(s.id,s.compute)
        need(original==old and len(segments)==11 and sum(r["new_keys"] for r in segments)==19642
             and segments[-1]["full_scope_complete"] and budget["charged_seconds"]<=budget["total_seconds"],
             "Segmented prior production is incomplete")
        initial = pin(SEGMENTS/"INITIAL_RETAINED.json")
        need(doc(checked(initial))["keys"]==9516,"Wrong failed-attempt retained prefix")
        lineage = {
            "initial_retained_keys":9516,"new_keys_from_successful_segments":19642,
            "original_failed_attempts":initial,"compute_segments":segments,"logical_compute_budget":budget,
        }
        real_node = pin(controller.node_file(s.compute))
    else:
        gc_meta, = (a for a in doc(GC/"NODE_MANIFEST.json")["jobs"] if a["scope"]==s.id)
        real_node = gc_meta["node"]
        final_node=doc(checked(real_node))
        need(checked(final_node["runtime_binding"]["original_node"])==native_plan,"Unrelated archived production node")
        lineage={"initial_retained_keys":0,"new_keys_from_single_fresh_compute":row["keys"]}
    for ref in old["task"]["inputs"]+old["code_pins"]:
        checked(ref)
    need(entry in old["code_pins"],"Original adapter not in frozen plan")
    receipt = doc(s.compute_receipt)
    need(receipt["phase"]=="compute" and receipt["attempt"]==s.compute and receipt["mode"]==s.mode,
         "Archived compute phase or attempt mismatch")
    real_exit = exit_readback(s.compute_receipt,final_node,"command")
    bridge = doc(s.compute_receipt.with_name("RUNTIME_LOGICAL_BRIDGE.json"))
    need(bridge["runtime_node"]==real_node and bridge["runtime_task_identity"]==final_node["identity"]
         and bridge["logical_task_identity"]==old["identity"] and bridge["actual_adapter_pid"]==real_exit["adapter_pid"],
         "Original runtime/logical compute mismatch")
    ready=doc(s.ready)
    plan=doc(checked(ready["plan"]))
    p=plan["exact_scope"]
    need(ready["key_count"]==p["keys"]==row["keys"] and ready["task_identity"]==old["identity"]
         and ready["input_io"]["pid"]==real_exit["adapter_pid"] and ready["input_io"]["original_quote_opens"]==0
         and p["canonical_keys_sha256"]==row["full_key_sha256"] and row["overlay_keys"]==0,"Wrong complete product")
    targets={f'{g}_{n["sequence"]:02}':n for g,group in plan["phase_keys"].items() for n in group["microbatches"]}
    actual={}
    refset=[]
    for ref in ready["commits"]:
        d=doc(checked(ref))
        k=d["part"]
        need(k not in actual and k in targets and d["keys"]==targets[k]["keys"] and
             d["key_sha256"]==targets[k]["expected_canonical_key_sha256"],"Archived part hash/key mismatch")
        actual[k]=d
        refset.extend([ref,*d["files"].values(),*d["coordinate_pins"]])
    need(actual.keys()==targets.keys(),"Some old production parts are missing")
    for ref in refset:
        checked(ref)
    return old,final_node,lineage | {
        "retained_compute_exit":real_exit,"original_node":pin(native_plan),"historical_runtime_node":real_node,
        "original_entry":entry,"production_ready":pin(s.ready),"production_members":refset,
        "production_parts":len(actual),
    }


def protect(s):
    install_write_boundary(s.local)
    def reject_payload(event,args):
        if event=="open" and not isinstance(args[0],int):
            path=Path(os.fsdecode(args[0])).resolve()
            if path.is_relative_to(ROOT) and path.suffix in {".parquet",".zip",".gz",".arrow"}:
                need(any(path.is_relative_to(base) for base in (s.output,s.b_home,s.local)),
                     f"Blocked binary input outside retained results and frozen B oracle: {path}")
    sys.addaudithook(reject_payload)


def entry(s):
    protect(s)
    pre=doc(s.local/"PRECHECK.json")
    node=doc(s.local/"NODE.json")
    original=checked(pre["retained"]["original_entry"])
    source=original.read_text()
    edits={
        'HOME = Path(__file__).resolve().parent':f"HOME = Path({str(LEGACY)!r})",
        'directory = HOME / "native_state/attempts" / scope / f"{phase}-001"':f"directory = Path({str(s.receipts)!r})",
        'os.environ["PIPELINE_TASK_IDENTITY"] == node["identity"]':
            'os.environ["PIPELINE_TASK_IDENTITY"] == RUNTIME["identity"]',
        'os.environ["PIPELINE_ATTEMPT"] == "1"':f'os.environ["PIPELINE_ATTEMPT"] == "{s.check}"',
        'os.environ["PIPELINE_RUN_MODE"] == "fresh"':f'os.environ["PIPELINE_RUN_MODE"] == "{s.mode}"',
        'command = node["task"]["command" if phase == "compute" else "check_command"]':
            'command = RUNTIME["task"]["check_command"]',
        'mode="fresh", index=1,':f'mode="{s.mode}", index={s.check},',
        'settled_compute=1':f'settled_compute={s.compute}',
        '(annual.produce if phase == "compute" else annual.independent)(scope, out, env, adoption, policy, loaded)':
            'annual.independent(scope, out, env, adoption, policy, loaded)',
    }
    marker="loaded = annual.binding(scope, adoption, policy, inventory, row)"
    for a,b in edits.items():
        need(source.count(a)==1,f"Original check adapter drift: {a}")
        source=source.replace(a,b)
    need(source.count(marker)==1,"Original binding call drift")
    source=source.replace(marker,marker+"""
old_actual_completion = annual.actual_completion

def retained_actual_completion(out, env, *args, **kwargs):
    return old_actual_completion(out, env | {"directory": ORIGINAL_ATTEMPTS}, *args, **kwargs)

annual.actual_completion = retained_actual_completion
""")
    sys.argv=[str(original),"check",s.id]
    exec(compile(source,str(original),"exec"),{
        "__name__":"__isolated_check__","__file__":str(original),"RUNTIME":node,"ORIGINAL_ATTEMPTS":s.prior
    })


def native_supervisor(s):
    m=module("_original_check_supervisor",NATIVE)
    m.ID,m.ATTEMPT,m.HERE=s.id,s.check,s.local
    if s.mode=="checkpoint":
        raw=NATIVE.read_text()
        fn,=(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=="phase")
        body=ast.get_source_segment(raw,fn)
        need(body.count('"fresh"')==2,"Native supervisor checkpoint mode drift")
        exec(compile(body.replace('"fresh"','"checkpoint"'),str(NATIVE),"exec"),vars(m))
    return m


def run(s):
    # Only one private comparison process is launched for this bucket-year.
    row, baseline=reconcile(s.id,doc(INVENTORY))
    need(row["route"]=="WAIT_B101_EXPECTATION_AND_ADOPTION" and not row["overlay_keys"]
         and row["source_expectation_keys"]==1464,"Frozen B scope is not admitted")
    old, real_node, retained_proof=retained(s,row)
    old_check=stopped(s)
    policy=doc(checked(old["execution_scope"]))
    b_ref=policy["annual"][s.id]["expected_ready"]
    frozen=doc(checked(b_ref))["years"][str(s.year)]
    need(frozen["full_key_sha256"]==row["full_key_sha256"] and
         frozen["sample_keys_sha256"]==row["source_expectation_keys_sha256"],"B expectation differs from inventory")
    mem=subprocess.check_output(["memory_pressure","-Q"],text=True)
    need(int(mem.split("free percentage:")[1].split("%")[0])>=20,"Insufficient headroom")
    holders=subprocess.run(["lsof","-Fnpc",str(LOCK)],capture_output=True,text=True).stdout
    s.local.mkdir()
    pre={"scope":s.id,"retained":retained_proof,"older_check":old_check,"axis":baseline["axis"],
         "formal_ledger":baseline["events"],"formal_progress":baseline["progress"],
         "expected":frozen,"expected_pin":b_ref,"observed_heavy_lock_open_fds":holders.splitlines()}
    save(s.local/"PRECHECK.json",pre)
    task=old["task"] | {"cwd":str(s.local),
        "check_command":[str(ROOT/".venv-qlib/bin/python"),"-B","-u",str(Path(__file__)),"child",s.id]}
    binding={"task":task,"old_logical_identity":old["identity"],"old_compute":retained_proof["retained_compute_exit"]["receipt"],
             "retained_node":retained_proof["historical_runtime_node"],"adapter":pin(Path(__file__)),"check_attempt":s.check}
    node=old | {"identity":digest(binding),"task":task,"binding":binding}
    need(node["check_resource"]==real_node["check_resource"],"Original check budget changed")
    save(s.local/"NODE.json",node)
    (s.local/"scratch").mkdir()
    os.environ["TMPDIR"]=str(s.local/"scratch")
    m=native_supervisor(s)
    for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT):
        signal.signal(sig,m.stop)
    with (s.local/"private-check.lock").open("xb") as lease:
        fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
        receipt_path=m.phase(s.state,node,"check",lease.fileno())
    r=doc(receipt_path)
    m.checked_receipt(receipt_path,node | {"identity":old["identity"]})
    e=exit_readback(s.receipts/"exit.json",node,"check_command")
    c=doc(s.receipts/"exit.json")
    need(c["attempt"]==s.check and c["mode"]==s.mode and e["peak_group_rss_sampled"]<=node["check_resource"]["rss_bytes"],
         "Private native proof/resource mismatch")
    comp=s.receipts/"independent_comparison/result.json"
    d=doc(comp)
    metrics=d["years"][str(s.year)]
    need(metrics["full_keys"]==frozen["full_keys"] and metrics["sample_keys"]==frozen["sample_keys"]
         and metrics["sample_states"]==frozen["states"] and metrics["differences"]=={"structure":0,"sample":0}
         and r["comparison"]["abs"]==1e-12 and r["comparison"]["rel"]==1e-10,
         "Frozen B sample coverage or comparison mismatch")
    need(r["scope"]["full_key_sha256"]==frozen["full_key_sha256"] and
         r["scope"]["sample_key_sha256"]==frozen["sample_keys_sha256"] and
         not any(d[k] for k in ("raw_market_opens","A73_quote_payload_opens","not_released_results_opened","labels_or_effects")),
         "Frozen B keys or raw-market read boundary mismatch")
    for ref in r["observed"]["pins"]+r["artifacts"]:
        checked(ref)
    need(stopped(s)==old_check,"Historical checker state changed")
    checked(pre["formal_ledger"])
    checked(pre["formal_progress"])
    save(s.local/"VERIFIED.json",{
        "status":"PASS","scope":s.id,"new_exit":e,"B_raw_receipt":pin(receipt_path),"B_report":pin(comp),
        "B_summary":metrics,"retained_product":retained_proof["production_ready"],
        "encoded_current_payload_bytes":d["real_output_and_oracle_budget"]["current_payload"],
        "raw_market_opens":0,"production_recomputed":False,"old_checker_resumed":False,"formal_write":False,
    })


if __name__=="__main__":
    if sys.argv[1:]==["scan"]:
        inventory_scan()
    elif len(sys.argv)==3 and sys.argv[1] in ("run","child") and sys.argv[2] in PROFILES:
        s=Scope(sys.argv[2])
        (run if sys.argv[1]=="run" else entry)(s)
    else:
        raise SystemExit("Use scan or run BUCKET_YEAR")
