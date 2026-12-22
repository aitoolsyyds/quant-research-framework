"""Run only the released month61.33.2013 binding with the parent and private leases."""
import ast
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import signal
import stat
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from pair_parent import (DAY, MONTH, MONTHLY, PY, REAL_LOCK, RELEASE, ROOT, checked, load_release, need, now,
                         pin, read, real_formal, runtime, seal)


def checked_artifact(ref):
    # The original validator serializes artifact summaries without the pin's byte count.
    need(isinstance(ref,dict) and set(ref) in ({"path","sha256"},{"path","sha256","bytes"}),
         "MONTHLY_ARTIFACT_REF_SHAPE")
    path=Path(ref["path"])
    actual=pin(path)
    need(actual["sha256"]==ref["sha256"],f"MONTHLY_ARTIFACT_SHA256_DRIFT {path}")
    if "bytes" in ref:
        need(type(ref["bytes"]) is int and actual["bytes"]==ref["bytes"],f"MONTHLY_ARTIFACT_SIZE_DRIFT {path}")
    return path


def retained_verifier(source, values):
    body=source.read_text()
    names={"verify_retained","verify"}
    selected=[ast.get_source_segment(body,x) for x in ast.parse(body).body
              if isinstance(x,ast.FunctionDef) and x.name in names]
    need(len(selected)==2,"ORIGINAL_MONTH_VERIFY_ENTRY_DRIFT")
    excerpt="\n\n".join(selected)
    evidence_loop='for ref in receipts["observed"]["pins"]+receipts["artifacts"]:\n        checked(ref)'
    separate_refs=('for ref in receipts["observed"]["pins"]:\n        checked(ref)\n'
                   '    for ref in receipts["artifacts"]:\n        checked_artifact(ref)')
    need(excerpt.count(evidence_loop)==1,"ORIGINAL_MONTH_ARTIFACT_LOOP_DRIFT")
    values["checked_artifact"]=checked_artifact
    exec(compile(excerpt.replace(evidence_loop,separate_refs),str(source),"exec"),values)
    return values


def enter(job, expected):
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and job.is_absolute() and job.resolve()==job
         and job.parent==HERE/"controller_runs","REAL_MONTH_CONTROLLER_JOB_REQUIRED")
    authorization=job/"MONTHLY_DISPATCH_AUTHORITY.json"
    need(pin(authorization)["sha256"]==expected,"MONTHLY_AUTHORITY_PIN")
    ticket=read(authorization)
    supplied=checked(ticket["release"])
    need(supplied==RELEASE,"MONTHLY_RELEASE_PATH")
    release,_=load_release(ticket["release"]["sha256"])
    need(release.get("formal_slot_issued") is True,"CANDIDATE_HAS_NO_PRODUCTION_SLOT")
    native,identity,_=runtime(release["installed"])
    need(ticket["parent_pid"]==os.getppid() and tuple(ticket["parent_identity"])==identity(os.getppid()),
         "MONTHLY_ACTUAL_CONTROLLER_PID")
    slot=read(checked(ticket["slot"]))
    need(ticket["exact_lock_path"]==str(REAL_LOCK) and slot["tasks"]==[DAY,MONTH]
         and slot["controller_pid"]==os.getppid() and datetime.now(timezone.utc)<datetime.fromisoformat(slot["end_at"]),
         "MONTHLY_CONTROLLER_SLOT_INACTIVE")
    known=read(checked(ticket["acquisition"]))
    need(known["pid"]==os.getppid() and known["path"]==str(REAL_LOCK)
         and known["mode"]=="real" and known["fd"]==ticket["fd"],"MONTHLY_LOCK_ACQUISITION_RECEIPT")
    day=read(checked(ticket["completed_daily_plan"]))
    need(day["task"]==DAY and day["runs_production"] is False,"MONTHLY_REQUIRES_SETTLED_DAILY_PREPARATION")
    # After launching the sibling, its private state may legitimately exist. Re-read only
    # the monthly owner here; the common parent checks both were absent as one admission.
    pair=read(checked(release["source"]["pair_configuration"]))
    reference=pair["frozen_pair"]["monthly"]["binding"]
    need(reference==ticket["month"],"MONTHLY_CONTROL_PATH")
    control=read(checked(reference))
    real_formal()
    node=read(checked(control["node"]))
    readset_ref=control["year_readset"]
    readset=read(checked(readset_ref))
    task=node["task"]
    root=Path(control["owner"])
    state=Path(control["planned_state"])
    output=Path(control["planned_output"])
    private=Path(control["owner_evidence"]["legacy_bucket_lease"])
    exact_private=ROOT/("因子研究与量化选股/Goal接手推进_2026-12-03/"
                                   "month61_fresh571_parallel_v1/bucket_leases/bucket_33.lock")
    need(private==exact_private and private.resolve()==private and root==MONTHLY/"wave16"/MONTH and root.resolve()==root
         and state==root/"native_state" and output==root/"runs"/MONTH,"MONTHLY_OWNER_OR_PRIVATE_LOCK_DRIFT")
    from contracts import digest
    from pipeline import inherited_production_lease
    fd=inherited_production_lease(ticket["fd"],REAL_LOCK,state)
    shared=os.fstat(fd)
    need((shared.st_dev,shared.st_ino)==(ticket["device"],ticket["inode"])==(known["device"],known["inode"]),
         "MONTHLY_INHERITED_DESCRIPTOR_INODE")
    need(task["id"]==MONTH and task["cwd"]==str(root) and task["outputs"]==[str(output)] and task["timeout_seconds"]==3600
         and digest(node["isolated_binding"])==node["identity"]==control["native_task_identity"]
         and node["isolated_binding"]["year_readset"]==readset_ref and readset["scope"]==MONTH,
         "MONTHLY_FROZEN_TASK_IDENTITY")
    for ref in (*task["inputs"],*node["code_pins"],*node["isolated_binding"].values()):
        if isinstance(ref,dict) and "path" in ref:
            if Path(ref["path"])==PY:
                need(pin(PY,executable=True)==ref,"MONTHLY_PINNED_PYTHON_CHANGED")
            else:
                checked(ref)

    raw=os.open(private,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    with os.fdopen(raw,"rb") as local:
        info=os.fstat(local.fileno())
        need(stat.S_ISREG(info.st_mode) and info.st_nlink==1 and (info.st_dev,info.st_ino)!=(shared.st_dev,shared.st_ino),
             "MONTHLY_DISTINCT_PRIVATE_LOCK_REQUIRED")
        fcntl.flock(local,fcntl.LOCK_EX|fcntl.LOCK_NB)
        need(not any(p.exists() for p in (state,output,root/"VERIFIED.json",root/"compute-001-control",root/"check-001-control")),
             "MONTHLY_EXISTING_OR_UNSETTLED_OUTPUT_RETAINED")
        seal(job/"MONTH_PRIVATE_LOCK.json",{"at":now(),"pid":os.getpid(),"identity":identity(os.getpid()),
                                        "private_path":str(private),"private_fd":local.fileno(),"private_inode":info.st_ino,
                                        "inherited_shared_fd":fd,"shared_inode":shared.st_ino})
        sys.path.insert(0,str(MONTHLY/"wave2"))
        from resume_monthly import historical_paths
        from finalize import exit_readback
        need(not any(p.exists() for p in historical_paths(MONTH)),"MONTHLY_HISTORICAL_OWNER_PRESENT")
        for item in readset["prepared_payloads"]+readset["public_references"]+readset["B_payloads"]:
            checked(item)
        (root/"scratch").mkdir(exist_ok=True)
        os.environ["TMPDIR"]=str(root/"scratch")
        for sig in (signal.SIGTERM,signal.SIGINT,signal.SIGHUP):
            signal.signal(sig,native.stop)
        for phase in ("compute","check"):
            control_dir=root/f"{phase}-001-control"
            control_dir.mkdir()
            native.ID,native.HERE,native.ATTEMPT=MONTH,control_dir,1
            receipt=native.phase(state,node,phase,local.fileno(),mode="fresh",timeout_seconds=3600,
                                 production_lease_fd=fd,production_lease_path=REAL_LOCK)
            if phase=="check":
                native.checked_receipt(receipt,node)
        runner=checked(release["source"]["frozen_month_verify"])
        def note(event,**fields):
            seal(job/"MONTHLY_NATIVE_VERIFIED.json",{"at":now(),"event":event,"scope":MONTH,**fields})
        def save(path,body):
            need(path==root/"VERIFIED.json","MONTH_VERIFY_OUTSIDE_OWNER")
            seal(path,body)
        env={"doc":read,"pin":pin,"checked":checked,"need":need,"save":save,"note":note,"exit_readback":exit_readback,
             "RUN":root,"OUT":output,"STATE":state,"NODE":Path(control["node"]["path"]),"READSET":Path(readset_ref["path"]),
             "ATTEMPTS":state/"attempts"/MONTH,"SCOPE":MONTH,"YEAR":2013,"BUCKET":33}
        retained_verifier(runner,env)["verify"]()
        print(json.dumps(pin(root/"VERIFIED.json"),ensure_ascii=False))


if __name__=="__main__":
    path,digest=sys.argv[1:]
    enter(Path(path),digest)
