"""Prepare the next ordinary MONTH61 year with the verified Wave 7 resume implementation."""
from pathlib import Path
import subprocess
import sys

HERE=Path(__file__).resolve().parent
W7=HERE.parent/"wave7"
sys.path.insert(0,str(HERE.parent/"wave5"))
from check_batch import GC, HIST, LEGACY, ROOT, checked, doc, need, pin
from resume_monthly import LANE, LOCK, historical_paths

SCOPE="month61.33.2012"
W7_REF={"path":str(W7/"RESULT.json"),"sha256":"a7349cd722b31723106e34ee57a300805c27a5c4e4ec09673a558600eabc6eac"}


def target_ownership(scope):
    need(scope==SCOPE,"Target ownership checked for a different bucket-year")
    audit=HIST/"month61_remaining_failure_audit_20261204_v2/AUDIT.json"
    hits=[(f,r) for f in sorted((LANE/"lane_results").glob("lane*.json")) for r in doc(f) if r["bucket"]==33]
    lane,claim=hits[0]
    terminal=doc(checked(claim["receipt"]))
    need(len(hits)==1 and claim["status"]=="BUCKET_RESOURCE_STOP_PRESERVED_OTHER_BUCKETS_INDEPENDENT"
         and terminal["status"]=="PARTIAL_STOPPED_FOR_REVIEW"
         and scope in doc(audit)["resource_bucket_deferred_unattempted"]
         and scope not in terminal["completed"]+terminal["failed"]
         and not any(p.exists() for p in historical_paths(scope)), "Historical output or lane ownership changed")
    processes=subprocess.check_output(["ps","-ww","-axo","pid,ppid,pgid,stat,command"],text=True)
    old=[]
    for line in processes.splitlines()[1:]:
        pid,_,_,state,command=line.split(maxsplit=4)
        if command.startswith("/Library/Frameworks/Python.framework/"):
            need(scope not in command, "Target bucket-year already appears in a live native process")
            if str(HIST) in command and "month61" in command:
                need(state.startswith(("T","Z")),"Old MONTH61 worker is active")
                old.append(line.strip())
    return {"legacy_bucket_lease":str(LANE/"bucket_leases/bucket_33.lock"),
            "earlier_stop":claim["receipt"],"historical_audit":pin(audit),"lane_result":pin(lane),
            "live_stopped_monthly_processes":old,"unoccupied_historical_paths":[str(p) for p in historical_paths(scope)]}


def observe_shared_lock():
    """Record open holders without trying to claim their production flock."""
    st=LOCK.stat()
    p=subprocess.run(["lsof","-t",str(LOCK)],capture_output=True,text=True)
    ids=[v for v in p.stdout.splitlines() if v.isdecimal()]
    processes=subprocess.run(["ps","-ww","-o","pid,ppid,stat,command","-p",",".join(ids)],
                             capture_output=True,text=True).stdout.splitlines()[1:] if ids else []
    return {"acquisition_attempted":False,"device":st.st_dev,"inode":st.st_ino,
            "observed_open_pids":ids,"processes":[s.strip() for s in processes]}


def adapter():
    proof=doc(checked(W7_REF))
    ref=proof["runner"]
    source=checked(ref).read_text()
    changes={
        'import entry':'import next_entry as entry',
        'SCOPE="month61.34.2024"':'SCOPE="month61.33.2012"',
        'BUCKET,YEAR=34,2024':'BUCKET,YEAR=33,2012',
        'bucket_leases/bucket_34.lock':'bucket_leases/bucket_33.lock',
        'adapter=HERE/"entry.py"':'adapter=HERE/"next_entry.py"',
        'if __name__=="__main__":':'def dispatch():',
    }
    for before,after in changes.items():
        need(source.count(before)==1,f"Wave 7 recovery adapter drift: {before}")
        source=source.replace(before,after)
    # The original dispatch block becomes a function before installing scope-specific metadata providers.
    ns={"__file__":str(Path(__file__).resolve()),"__name__":"_verified_month61_recovery"}
    exec(compile(source,ref["path"],"exec"),ns)
    ns["ownership"]=target_ownership
    ns["lock_status"]=observe_shared_lock
    return ns


if __name__=="__main__":
    adapter()["dispatch"]()
