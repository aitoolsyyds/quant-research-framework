"""Exercise one failing branch at a time with the installed scheduler and a fake lock."""
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

HERE=Path(__file__).resolve().parent
MONTHLY=HERE.parent
SELF=Path(__file__).resolve()
MONTH="synthetic-month-33-2012"
DAY="synthetic-daily-51-2023"
MARKER="WAVE16_SYNTHETIC_FAILURE_ONLY"
LEASE="synthetic-production.lock"


def load(label, path):
    spec=importlib.util.spec_from_file_location(label,path)
    mod=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def read(path):
    return json.loads(path.read_bytes())


def write(path, body):
    path.write_text(json.dumps(body,ensure_ascii=False,indent=2)+"\n")


def lifecycle(root,role,suffix,code=0):
    path=root/role/"state/attempts"/(MONTH if role=="month" else DAY)/suffix
    native=read(path/"exit.json")
    require(native["native_exit"]==code,"Unexpected original native exit")
    if suffix.startswith("check"):
        require(read(path/"receipt.json")["status"]=="passed","Synthesized independent check did not pass")
    return native


def child(root,entry,manifest,stamp,fd,attempt,mode):
    require(root.parent.name.startswith("wave16-pair-failure-") and (root/"SYNTHETIC_MARKER").read_text()==MARKER,
            "SYNTHETIC_ROOT_REQUIRED")
    pkg=load("_wave16_installed_gate",entry)
    native=pkg.load_supervisor(manifest,stamp)
    place=root/"month"
    config=place/"config.json"
    require(read(config)["scope"]["origin"]=="SYNTHETIC","SYNTHETIC_PLAN_REQUIRED")
    state,_,nodes,_=native.load_plan(config,place/"policy.json",verify_inputs=True)
    node,=nodes.values()
    require(node["task"]["id"]==MONTH and state==place/"state","ONE_SYNTHETIC_MONTH_REQUIRED")
    state.mkdir(exist_ok=True)
    control=place/f"native_control_{attempt:03d}"
    control.mkdir()
    native.HERE,native.ID,native.ATTEMPT=control,MONTH,attempt
    for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT):
        signal.signal(sig,native.stop)
    with (state/"scheduler.lock").open("a+b") as private:
        fcntl.flock(private,fcntl.LOCK_EX|fcntl.LOCK_NB)
        options={"mode":mode,"production_lease_fd":fd,"production_lease_path":root/LEASE,"timeout_seconds":16}
        native.phase(state,node,"compute",private.fileno(),**options)
        b=native.phase(state,node,"check",private.fileno(),**options)
        result=native.checked_receipt(b,node)
        write(control/"CHECK_DONE.json",{"receipt":str(b),"identity":result,"supervisor_source":native.__file__})


def configure(root, role, versions, kit):
    root.mkdir()
    kit.configure(root,"inherited-pair",versions)
    (root/"SYNTHETIC_MARKER").write_text(MARKER)
    month=root/"month/config.json"
    control=read(month)
    control["tasks"][0]["resume_policy"]="checkpoint"
    write(month,control)
    day=root/"daily/config.json"
    control=read(day)
    control["tasks"][0].update(max_attempts=1,resume_policy="fresh_only")
    write(day,control)

    home=root/role
    worker=home/"synthetic_adapter.py"
    prefix='        exclusive_json(output/"computed_at.json",{"finished_ns":time.monotonic_ns()})'
    update=('''        checkpoint=output/"PART.json"
        if ATTEMPT=="1":
            exclusive_json(checkpoint,{"bound":73})
            time.sleep(10)
            return 13
        if os.environ["PIPELINE_RUN_MODE"]!="checkpoint" or json.loads(checkpoint.read_bytes())!={"bound":73}:
            raise RuntimeError("FROZEN_SYNTHETIC_CHECKPOINT_CHANGED")
''' if role=="month" else '''        exclusive_json(output/"PART.json",{"bound":79})
        return 13
''')
    code=worker.read_text()
    require(code.count(prefix)==1,"FIXTURE_CONTROL_HOOK_CHANGED")
    worker.write_text(code.replace(prefix,update+prefix))
    policy=home/"policy.json"
    control=read(policy)
    from hashlib import sha256
    for row in control["entries"]:
        for p in row["pins"]:
            if p["path"]==str(worker):
                p["sha256"]=sha256(worker.read_bytes()).hexdigest()
    write(policy,control)


def start(root,role,entry,manifest,stamp,fd,*,action="run",attempt=1,mode="fresh"):
    if role=="month":
        argv=[sys.executable,"-I","-B",str(SELF),"child",str(root),str(entry),manifest,stamp,str(fd),str(attempt),mode]
    else:
        place=root/role
        argv=[sys.executable,"-B",str(entry.parent/"scheduler_v2/pipeline.py"),"--config",str(place/"config.json"),
              "--policy",str(place/"policy.json"),action,
              "--production-lease-fd",str(fd),"--production-lease-path",str(root/LEASE)]
    log=root/role/("native.log" if attempt==1 and action=="run" else f"native-{action}-{attempt}.log")
    with log.open("xb") as out:
        process=subprocess.Popen(argv,pass_fds=(fd,),stdout=out,stderr=subprocess.STDOUT,
                                 stdin=subprocess.DEVNULL,start_new_session=True)
    return process,argv,log


def settle(processes):
    for process in processes:
        if process.poll() is None:
            process.terminate()
        process.wait(timeout=12)


def await_file(path):
    until=time.monotonic()+8
    while not path.is_file():
        require(time.monotonic()<until,"Synthetic checkpoint timeout")
        time.sleep(.02)


def execute_case(root,failed,entry,manifest,stamp,kit,versions):
    configure(root,failed,versions,kit)
    lease=root/LEASE
    survivor="daily" if failed=="month" else "month"
    path=lambda role:root/role/"outputs"/(MONTH if role=="month" else DAY)
    with lease.open("rb") as held:
        fcntl.flock(held,fcntl.LOCK_EX)
        lane={role:start(root,role,entry,manifest,stamp,held.fileno()) for role in ("month","daily")}
        children={role:val[0] for role,val in lane.items()}
        try:
            leaves=kit.observed(root,children,("month","daily"))
            require(kit.outsider(lease)=="DENIED" and all(set(v["descriptors"])=={"production","private"}
                                             for v in leaves.values()),"DUAL_LOCK_CHAIN_NOT_OBSERVED")
            for role in children:
                kit.release_job(root,role)
            if failed=="month":
                await_file(path(failed)/"PART.json")
                children[failed].send_signal(signal.SIGTERM)
            codes={role:p.wait(timeout=12) for role,p in children.items()}
        finally:
            settle(children.values())
        require(codes[survivor]==0 and codes[failed]!=0 and kit.outsider(lease)=="DENIED",
                "ONE_BRANCH_FAILURE_CHANGED_SUCCESSFUL_PEER")
    require(kit.outsider(lease)=="ACQUIRED","FAKE_SHARED_LEASE_NOT_FREED")
    pass_a=lifecycle(root,survivor,"compute-001")
    pass_b=lifecycle(root,survivor,"check-001")
    peer_status=root/survivor/"state/attempts"/(DAY if survivor=="daily" else MONTH)/"check-001"
    evidence_before={p:p.read_bytes() for p in (peer_status/"receipt.json",peer_status/"exit.json",path(survivor)/"COMMIT.json")}
    checkpoint=path(failed)/"PART.json"
    retained=checkpoint.read_bytes()
    if failed=="month":
        (path("month")/"observed_compute.json").rename(path("month")/"observed_compute_first.json")
    failed_path=root/failed/"state/attempts"/(MONTH if failed=="month" else DAY)/"compute-001/exit.json"
    failure=read(failed_path)
    require(failure["native_exit"]!=0 and failure["phase"]=="compute","NONZERO_NATIVE_PHASE_UNRECORDED")
    with lease.open("rb") as new:
        fcntl.flock(new,fcntl.LOCK_EX)
        second,args,log=start(root,failed,entry,manifest,stamp,new.fileno(),action="resume" if failed=="daily" else "run",
                              attempt=1 if failed=="daily" else 2,mode="checkpoint" if failed=="month" else "fresh")
        try:
            second_rc=second.wait(timeout=14)
        finally:
            settle([second])
    require(checkpoint.read_bytes()==retained and all(p.read_bytes()==value for p,value in evidence_before.items())
            and kit.outsider(lease)=="ACQUIRED","UNRELATED_PEER_CHANGED_DURING_RECOVERY")
    terminal={"command":args,"exit":second_rc,"failed_initial_native_exit":failure,"gate_adapters":leaves,
              "first_command":{role:val[1] for role,val in lane.items()},"retained_checkpoint":json.loads(retained),
              "first_parent_exits":codes,"sibling":{"role":survivor,"compute":pass_a,"check":pass_b,"unchanged":True}}
    if failed=="month":
        recover=[lifecycle(root,failed,stage) for stage in ("compute-002","check-002")]
        require(second_rc==0 and all(r["mode"]=="checkpoint" for r in recover),"MONTH_NATIVE_RETRY_FAILED")
        terminal["recovery_native"]=recover
    else:
        db=root/"daily/state/pipeline.sqlite3"
        with sqlite3.connect(db.as_uri()+"?mode=ro",uri=True) as con:
            state,a,b=con.execute("SELECT state,compute_attempts,check_attempts FROM tasks WHERE id=?",(DAY,)).fetchone()
        require(second_rc!=0 and state in {"failed","blocked"} and (a,b)==(1,0)
                and not (failed_path.parent.parent/"compute-002").exists(),"FRESH_ONLY_DAILY_REUSED_PARTIAL")
        terminal["fresh_only_after_resume"]={"state":state,"compute_attempts":a,"check_attempts":b,
                                             "stdout":log.read_text(),"new_compute_spawned":False}
    return terminal


def main():
    kit=load("_wave13_synthetic_support",MONTHLY/"wave13/acceptance.py")
    versions=read(MONTHLY/"wave13/RELEASE.json")
    inst=read(MONTHLY/"wave14/INSTALL.json")
    entry=Path(inst["entry_path"])
    manifest,stamp=inst["manifest_sha256"],inst["path_binding_sha256"]
    report={}
    with TemporaryDirectory(prefix="wave16-pair-failure-",dir=HERE) as temp:
        root=Path(temp).resolve()
        for role in ("month","daily"):
            report[role]=execute_case(root/role,role,entry,manifest,stamp,kit,versions)
        archive=HERE/"FAILURE_NATIVE_EVIDENCE"
        archive.mkdir()
        from hashlib import sha256
        saved={}
        for file in sorted(root.rglob("*")):
            if file.is_file() and (file.name in {"exit.json","receipt.json","PART.json","observed_compute.json",
                                                   "CHECK_DONE.json","native.log","native-run-2.log","native-resume-1.log"}
                                   or file.name=="observed_compute_first.json"):
                name=file.relative_to(root)
                dst=archive/name
                dst.parent.mkdir(parents=True,exist_ok=True)
                dst.write_bytes(file.read_bytes())
                saved[str(name)]={"path":str(dst),"sha256":sha256(dst.read_bytes()).hexdigest(),"bytes":dst.stat().st_size}
    write(HERE/"SYNTHETIC_PAIR_FAILURE.json",{"status":"PASS_SYNTHETIC_PER_LANE_FAILURE_CONTRACT",
          "scenarios":report,"archived_evidence":saved,"real_payload_opened":False,
          "real_lock_touched":False,"formal_write":False,"production_version_changed":False})
    print("PASS managed month SIGTERM with checkpoint; daily partial fresh-only refusal; successful sibling hashes preserved")


if __name__=="__main__":
    if sys.argv[1:] and sys.argv[1]=="child":
        root,entry,manifest,stamp,fd,attempt,mode=sys.argv[2:]
        child(Path(root),Path(entry),manifest,stamp,int(fd),int(attempt),mode)
    else:
        main()
