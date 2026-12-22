"""Exercise inherited flock ownership and checkpoint replay with synthetic subprocesses only."""
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

SCRIPT=Path(__file__).resolve()
LIVE="_SYNTHETIC_FLOCK_ONLY"
SCOPES=("monthly","daily")
TIMEOUT=12


def require(value,message):
    if not value:
        raise RuntimeError(message)


def now():
    return time.monotonic_ns()


def wait_for(predicate,label,seconds=TIMEOUT):
    stop=time.monotonic()+seconds
    while time.monotonic()<stop:
        got=predicate()
        if got:
            return got
        time.sleep(.025)
    raise TimeoutError(label)


def ensure_temp(root):
    require(root.name.startswith("case_") and root.parent.name.startswith("v12-synthetic-flock-")
            and (root.parent/LIVE).read_text()=="synthetic flock experiment\n",
            "A generated synthetic directory is required")


def atomic(path,value):
    """Publish a single untouched commit file or receipt."""
    temp=path.with_name(f".{path.name}.{os.getpid()}.tmp")
    raw=(json.dumps(value,sort_keys=True,separators=(",",":"))+"\n").encode()
    with temp.open("xb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    try:
        os.link(temp,path)
    finally:
        temp.unlink()
    dir_fd=os.open(path.parent,os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
    return sha256(raw).hexdigest()


def gate(path):
    wait_for(path.exists,str(path))


def load(path):
    return json.loads(path.read_bytes())


def marker(path):
    atomic(path,{"at_ns":now(),"test_pid":os.getpid()})


def process(args):
    return subprocess.Popen([sys.executable,"-B",str(SCRIPT),*map(str,args)],start_new_session=True,
                            stdin=subprocess.DEVNULL)


def launch(args,descriptors):
    return subprocess.Popen([sys.executable,"-B",str(SCRIPT),*map(str,args)],start_new_session=True,
                            stdin=subprocess.DEVNULL,pass_fds=descriptors)


def identity(fd):
    st=os.fstat(fd)
    return [st.st_dev,st.st_ino]


def probe(path):
    with path.open("rb") as candidate:
        try:
            fcntl.flock(candidate,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        return True


def scoped_lock(root):
    return root/"synthetic-global.lock"


def usage():
    r=resource.getrusage(resource.RUSAGE_SELF)
    return {"user_cpu_seconds":r.ru_utime,"system_cpu_seconds":r.ru_stime,
            "process_max_rss_bytes":r.ru_maxrss*(1 if sys.platform=="darwin" else 1024)}


def rss(groups):
    table=subprocess.check_output(["/bin/ps","-axo","pid=,pgid=,rss=,state="],text=True)
    selected={str(g):0 for g in groups}
    for line in table.splitlines():
        pid,group,size,state=line.split()
        if group in selected and not state.startswith("Z"):
            selected[group]+=int(size)*1024
    return {"at_ns":now(),"bytes_by_group":selected}


def is_live(pid):
    p=subprocess.run(["/bin/ps","-p",str(pid),"-o","state="],text=True,capture_output=True)
    return p.returncode==0 and bool(p.stdout.strip()) and not p.stdout.strip().startswith("Z")


def value(scope,part):
    return {"workflow":scope,"part":part,"values":[part+10,part+20]}


def worker(root,scope,attempt,fd):
    ensure_temp(root)
    require(scope in SCOPES and attempt in (1,2),"Known synthetic workflow")
    own=root/scope
    here=own/f"attempt-{attempt}"
    here.mkdir()
    started=now()
    mem=bytearray(8*1024**2)
    for offset in range(0,len(mem),4096):
        mem[offset]=attempt
    with scoped_lock(root).open("rb") as source:
        require(identity(fd)==identity(source.fileno()),"Inherited descriptor points to another fixture")
    fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    first=own/"part-1.json"
    reused=first.exists()
    require(reused==(attempt==2),"Recovery must see the original committed partition")
    if reused:
        require(load(first)==value(scope,1),"Recovered committed result differs")
    else:
        atomic(first,value(scope,1))
    atomic(here/"checkpoint.json",{"scope":scope,"attempt":attempt,"pid":os.getpid(),"pgid":os.getpgrp(),
           "fd":fd,"lock_identity":identity(fd),"reused":int(reused),"start_ns":started})
    gate(root/"finish")
    require(mem[0]==attempt,"Page touches retained until measurement")
    atomic(own/"part-2.json",value(scope,2))
    final={"scope":scope,"attempt":attempt,"pid":os.getpid(),"pgid":os.getpgrp(),"reused_parts":int(reused),
           "new_parts":2-int(reused),"outputs":[p.name for p in sorted(own.glob("part-*.json"))],
           "wall_seconds":(now()-started)/1e9,"finished_ns":now()} | usage()
    atomic(here/"native_receipt.json",final)


def pair_broker(root):
    ensure_temp(root)
    with scoped_lock(root).open("rb") as lease:
        fcntl.flock(lease,fcntl.LOCK_EX)
        fd=lease.fileno()
        jobs={scope:launch(("worker",root,scope,1,fd),(fd,)) for scope in SCOPES}
        try:
            atomic(root/"broker.json",{"pid":os.getpid(),"inode":identity(fd),"started_ns":now()})
            gate(root/"interrupt")
            p=jobs["monthly"]
            p.kill()
            atomic(root/"crash.json",{"pid":p.pid,"exit":p.wait(timeout=TIMEOUT),"at_ns":now()})
            jobs["monthly"]=launch(("worker",root,"monthly",2,fd),(fd,))
            rc={s:c.wait(timeout=TIMEOUT) for s,c in jobs.items()}
            require(rc=={"monthly":0,"daily":0},"Synthetic recovery produced a nonzero exit")
            atomic(root/"broker_result.json",{"exit":rc,"both_children_drained":True,"still_locked":not probe(scoped_lock(root)),
                                              "end_ns":now()})
        finally:
            for child in jobs.values():
                if child.poll() is None:
                    child.kill()
                    child.wait()


def pair(root):
    for scope in SCOPES:
        (root/scope).mkdir()
    broker=process(("pair_broker",root))
    try:
        monthly=root/"monthly/attempt-1/checkpoint.json"
        daily=root/"daily/attempt-1/checkpoint.json"
        wait_for(lambda: monthly.exists() and daily.exists(),"Both synthetic first commits")
        leaves=[load(monthly),load(daily)]
        first=sha256((root/"monthly/part-1.json").read_bytes()).hexdigest()
        seen=[rss([x["pgid"] for x in leaves]) for _ in range(3)]
        require(all(x["lock_identity"]==load(root/"broker.json")["inode"] for x in leaves),
                "Both workers must inherit the one lease")
        require(all(all(n>0 for n in s["bytes_by_group"].values()) for s in seen),"Resident memory samples missing")
        require(not probe(scoped_lock(root)),"Independent contender acquired while both writers active")
        marker(root/"interrupt")
        recovery=root/"monthly/attempt-2/checkpoint.json"
        wait_for(recovery.exists,"Recovered monthly checkpoint")
        restored=load(recovery)
        crash=load(root/"crash.json")
        require(crash["pid"]==leaves[0]["pid"] and crash["exit"]==-signal.SIGKILL and restored["pid"]!=crash["pid"]
                and restored["reused"]==1 and is_live(leaves[1]["pid"]),"Wrong isolated restart or other worker lost")
        require(sha256((root/"monthly/part-1.json").read_bytes()).hexdigest()==first,
                "Original part changed during recovery")
        require(not probe(scoped_lock(root)),"Independent contender acquired during retry")
        seen.append(rss([restored["pgid"],leaves[1]["pgid"]]))
        marker(root/"finish")
        require(broker.wait(timeout=TIMEOUT)==0 and probe(scoped_lock(root)),"Broker leaked lock after both exits")
        terminal=load(root/"broker_result.json")
        require(terminal["still_locked"],"Parent lost lock before final readback")
        records=[load(root/scope/f"attempt-{attempt}"/"native_receipt.json")
                 for scope,attempt in (("monthly",2),("daily",1))]
        require(all(r["outputs"]==["part-1.json","part-2.json"] for r in records)
                and records[0]["reused_parts"]==1 and records[0]["new_parts"]==1,
                "Recovery duplicated or overwrote committed partitions")
        overlap_ns=min(crash["at_ns"],records[1]["finished_ns"])-max(x["start_ns"] for x in leaves)
        require(overlap_ns>0,"No measured overlap")
        return {"actual_started":leaves,"first_monthly_commit_sha256":first,"retained_commit_unchanged":True,
                "real_interruption":crash,"recovery_checkpoint":restored,"terminal_workers":records,
                "group_samples":seen,"first_attempt_overlap_seconds":overlap_ns/1e9,
                "independent_competitor_denied_while_both_live_and_during_retry":True,
                "independent_competitor_admitted_after_last_close":True,"terminal_parent":terminal}
    finally:
        if broker.poll() is None:
            broker.kill()
            broker.wait()
        if not (root/"finish").exists():
            marker(root/"finish")


def guardian_leaf(root,private,shared):
    ensure_temp(root)
    data={"pid":os.getpid(),"pgid":os.getpgrp(),"private_lock_identity":identity(private),
          "includes_global":shared>=0}
    if shared>=0:
        data["global_lock_identity"]=identity(shared)
    atomic(root/"leaf.json",data)
    gate(root/"finish")
    atomic(root/"leaf_exited_work.json",{"pid":os.getpid(),"work_completed":True})


def daily_model(root,global_fd,forward):
    ensure_temp(root)
    with (root/"synthetic-private.lock").open("rb") as private:
        fcntl.flock(private,fcntl.LOCK_EX)
        local_fd=private.fileno()
        leaf=launch(("guardian_leaf",root,local_fd,global_fd if forward else -1),
                    (local_fd,global_fd) if forward else (local_fd,))
        atomic(root/"guardian.json",{"pid":os.getpid(),"leaf_pid":leaf.pid,"global":identity(global_fd)})
        gate(root/"abort_guardian")
        os.kill(os.getpid(),signal.SIGKILL)


def broker_model(root,forward):
    ensure_temp(root)
    with scoped_lock(root).open("rb") as lease:
        fcntl.flock(lease,fcntl.LOCK_EX)
        child=launch(("daily_model",root,lease.fileno(),forward),(lease.fileno(),))
        atomic(root/"model_broker.json",{"pid":os.getpid(),"guardian":child.pid,"measured_lock":identity(lease.fileno())})
        child.wait()


def crash_propagation(root,forward):
    (root/"synthetic-private.lock").touch(exist_ok=False)
    broker=process(("broker_model",root,forward))
    try:
        wait_for(lambda:(root/"leaf.json").exists() and (root/"guardian.json").exists(),"Three-level fixture started")
        leaf,guard=load(root/"leaf.json"),load(root/"guardian.json")
        require(is_live(guard["pid"]) and is_live(leaf["pid"]) and not probe(scoped_lock(root)),
                "Initial lease proof missing")
        broker.kill()
        broker_rc=broker.wait()
        denied_after_parent=not probe(scoped_lock(root))
        require(broker_rc==-signal.SIGKILL and denied_after_parent,"Guardian did not retain global after parent death")
        marker(root/"abort_guardian")
        wait_for(lambda:not is_live(guard["pid"]),"Synthetic guardian self-killed")
        require(is_live(leaf["pid"]) and not (root/"leaf_exited_work.json").exists(),"Leaf no longer active")
        global_open=probe(scoped_lock(root))
        private_open=probe(root/"synthetic-private.lock")
        require(global_open is not bool(forward) and not private_open,
                "Leaf-only open-description test did not reach the required state")
        marker(root/"finish")
        wait_for(lambda:(root/"leaf_exited_work.json").exists() and probe(scoped_lock(root))
                 and probe(root/"synthetic-private.lock"),"Both descriptions close after leaf exit")
        return {"forwarded_both_descriptors":bool(forward),"leaf":leaf,"guardian":guard,
                "actual_broker_exit":broker_rc,"guardian_death_verified":True,
                "contender_denied_after_broker_death":denied_after_parent,
                "private_contender_admitted_while_leaf_active":private_open,
                "global_contender_admitted_while_leaf_active":global_open,"both_available_after_leaf_exit":True}
    finally:
        if broker.poll() is None:
            broker.kill()
            broker.wait()
        for file in ("abort_guardian","finish"):
            if not (root/file).exists():
                marker(root/file)


def unlock(root,fd):
    ensure_temp(root)
    fcntl.flock(fd,fcntl.LOCK_UN)
    atomic(root/"unlock_called.json",{"pid":os.getpid(),"descriptor":fd})


def explicit_unlock(root):
    with scoped_lock(root).open("rb") as owner:
        fcntl.flock(owner,fcntl.LOCK_EX)
        require(not probe(scoped_lock(root)),"Fixture was not initially owned")
        child=launch(("unlock",root,owner.fileno()),(owner.fileno(),))
        require(child.wait(timeout=TIMEOUT)==0 and probe(scoped_lock(root)),
                "Explicit unlock did not release the common description")
        return {"child_called_unlock":load(root/"unlock_called.json"),
                "contender_admitted_before_parent_closed_descriptor":True}


def experiment(path):
    require(path.parent==SCRIPT.parent and path.name.startswith("SYNTHETIC_"),
            "Report belongs beside this synthetic script")
    with TemporaryDirectory(prefix="v12-synthetic-flock-") as scratch:
        root=Path(scratch).resolve()
        (root/LIVE).write_text("synthetic flock experiment\n")
        cases={}
        for name in ("pair","private_only","forward_both","unlock"):
            case=root/f"case_{name}"
            case.mkdir()
            scoped_lock(case).touch(exist_ok=False)
            ensure_temp(case)
            cases[name]=case
        result={"status":"PASS","synthetic_data_only":True,"production_lock_touched":False,
                "pair_and_isolated_restart":pair(cases["pair"]),
                "daily_like_private_fd_only":crash_propagation(cases["private_only"],0),
                "full_global_fd_inheritance":crash_propagation(cases["forward_both"],1),
                "explicit_unlock_hazard":explicit_unlock(cases["unlock"]),
                "temporary_data_directory_removed_after_readback":True}
    atomic(path,result)
    print(json.dumps({"status":result["status"],"report":str(path),"sha256":sha256(path.read_bytes()).hexdigest()}))


if __name__=="__main__":
    op,*rest=sys.argv[1:]
    if op=="run":
        experiment(Path(rest[0]).resolve())
    else:
        allowed={"worker":(worker,(str,int,int)),"pair_broker":(pair_broker,()),
                 "daily_model":(daily_model,(int,int)),"guardian_leaf":(guardian_leaf,(int,int)),
                 "broker_model":(broker_model,(int,)),"unlock":(unlock,(int,))}
        fn,types=allowed[op]
        root,*values=rest
        fn(Path(root),*(conv(item) for conv,item in zip(types,values,strict=True)))
