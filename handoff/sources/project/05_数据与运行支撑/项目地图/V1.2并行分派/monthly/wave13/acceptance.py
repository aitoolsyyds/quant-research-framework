"""Run a sealed version selection against synthetic standalone-monthly and scheduler-daily jobs."""
from hashlib import sha256
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import runpy
import shutil
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

HERE=Path(__file__).resolve().parent
CATALOG=HERE/"RELEASE.json"
SCRIPT=Path(__file__).resolve()
SCOPE={"month":"synthetic-month-33-2012","daily":"synthetic-daily-51-2023"}
MARKER="SYNTHETIC_WAVE13_ONLY"


def require(ok,error):
    if not ok:
        raise RuntimeError(error)


def doc(p):
    return json.loads(p.read_bytes())


def seal(p,body):
    with p.open("x") as f:
        json.dump(body,f,ensure_ascii=False,indent=2)
        f.write("\n")


def ref(p):
    raw=p.read_bytes()
    return {"path":str(p),"sha256":sha256(raw).hexdigest(),"bytes":len(raw)}


def bound(p):
    path=Path(p["path"])
    require(ref(path)==p,f"SOURCE_VERSION_CHANGED {path}")
    return path


def matching_fd(fd,path):
    want=path.stat()
    got=os.fstat(fd)
    require((got.st_dev,got.st_ino)==(want.st_dev,want.st_ino),"INHERITED_LEASE_IDENTITY_MISMATCH")


def inherited_mode(version):
    return version == "inherited-pair"


def outsider(path):
    with path.open("rb") as adversary:
        try:
            fcntl.flock(adversary,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return "DENIED"
        return "ACQUIRED"


PROBE = '''
def inspect_fixture_leases(output, role):
    cfg=json.loads((output.parents[1]/"input.json").read_bytes())
    identities={}
    for label,name in cfg["fds"].items():
        f=Path(name).stat()
        identities[label]=(f.st_dev,f.st_ino)
    found={}
    for fd in range(3,128):
        try:
            info=os.fstat(fd)
        except OSError:
            continue
        for label,ids in identities.items():
            if ids==(info.st_dev,info.st_ino):
                found[label]=fd
    if found.keys()!=identities.keys():
        raise RuntimeError(f"SYNTHETIC_MISSING_LEASES {found!r}")
    loc=output if role=="compute" else Path(os.environ["PIPELINE_RECEIPT"]).parent
    exclusive_json(loc/f"observed_{role}.json",{"pid":os.getpid(),"pgid":os.getpgid(0),
                   "descriptors":found,"started_ns":time.monotonic_ns()})
'''


def configure(root,version,files):
    runtime=root/"runtime"
    scheduler=runtime/"scheduler_v2"
    fixtures=runtime/"validation"
    native=runtime/"tech265_capacity_native_run_v1"
    for d in (scheduler,fixtures,native):
        d.mkdir(parents=True,exist_ok=True)
    unique=[]
    for out,fileset in ((scheduler,files[version]["modules"]),(fixtures,files["fixture"]),
                        (native,{"run_once.py":files[version]["monthly_phase_supervisor"]})):
        for name,source in fileset.items():
            require(Path(name).name==name,"RUNTIME_MODULE_NAME_CHANGED")
            target=out/name
            shutil.copyfile(bound(source),target)
            require(ref(target)["sha256"]==source["sha256"],"SANDBOX_COPY_CHANGED")
            unique.append(ref(target))
    sys.path.insert(0,str(fixtures))
    Case=runpy.run_path(str(fixtures/"acceptance.py"))["Case"]
    Case.argv.__globals__["PIPELINE"]=scheduler/"pipeline.py"
    Case.__init__.__globals__["PYTHON"]=sys.executable
    runtime_task_paths={}
    lease_path=root/"synthetic-production.lock"
    lease_path.touch(exist_ok=False)
    for role,task_id in SCOPE.items():
        place=root/role
        place.mkdir()
        case=Case(place)
        descriptor_facts={
            "private":str(case.state/"scheduler.lock"),"production":str(lease_path),
        }
        if not inherited_mode(version):
            descriptor_facts.pop("private" if role=="month" else "production")
        case.input.write_text(json.dumps({"synthetic":True,"fds":descriptor_facts}))
        raw=case.worker.read_text()
        raw=raw.replace("\ndef compute(output, mode):",PROBE+"\n\ndef compute(output, mode):",1)
        raw=raw.replace('    if mode == "resumable":','''    if mode == "joint":
        inspect_fixture_leases(output,"compute")
        deadline=time.monotonic()+12
        while not (output.parents[1]/"FIXTURE_RELEASE").exists():
            if time.monotonic()>deadline:
                raise TimeoutError("SYNTHETIC_RELEASE_GATE")
            time.sleep(.02)
        exclusive_json(output/"computed_at.json",{"finished_ns":time.monotonic_ns()})
    elif mode == "resumable":''',1)
        raw=raw.replace("    build_check(output)\n    return 0","    inspect_fixture_leases(output,\"check\")\n    build_check(output)\n    return 0",1)
        case.worker.write_text(raw)
        case.add_registry()
        case.policy["entries"][0]["tail_regex"][2]+="|joint"
        case.config["resource_limits"]["production_slots"]=1
        output,_=case.add(task_id,mode="joint",timeout=20)
        case.save()
        runtime_task_paths[role]=str(output)
    snap={"marker":MARKER,"version":version,"exact_runtime":unique,"synthetic_task_outputs":runtime_task_paths}
    seal(root/"VERSION_AT_START.json",snap)
    return snap


def child_month(root,fd,lease_path=None,attempt=1,mode="fresh",private_only_fd=False):
    ctx=doc(root/"VERSION_AT_START.json")
    require(ctx["marker"]==MARKER and root.name.startswith("monthly-daily-integration-"),
            "Allow inherited monthly entry only inside the synthetic fixture")
    for entry in ctx["exact_runtime"]:
        bound(entry)
    place=root/"month"
    result_dir=place/"control" if attempt==1 else place/f"control-{attempt:03d}"
    result_dir.mkdir()
    runtime=root/"runtime"
    path=runtime/"tech265_capacity_native_run_v1/run_once.py"
    spec=importlib.util.spec_from_file_location("_original_native_phase",path)
    native=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(native)
    native.HERE,native.ID,native.ATTEMPT=result_dir,SCOPE["month"],attempt
    for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT):
        signal.signal(sig,native.stop)
    private,_,nodes,_=native.load_plan(place/"config.json",place/"policy.json",verify_inputs=True)
    node=nodes[SCOPE["month"]]
    private.mkdir(exist_ok=True)
    require(private==place/"state","Private state path changed")
    with (private/"scheduler.lock").open("a+b") as local:
        fcntl.flock(local,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if inherited_mode(ctx["version"]):
            native_fd=local.fileno() if private_only_fd else fd
            options={"production_lease_fd":native_fd,"production_lease_path":lease_path or root/"synthetic-production.lock",
                     "mode":mode,"timeout_seconds":15}
            month_phases(native,private,node,local.fileno(),**options)
        else:
            matching_fd(fd,root/"synthetic-production.lock")
            month_phases(native,private,node,fd)


def month_phases(native,state,node,fd,**options):
    native.phase(state,node,"compute",fd,**options)
    check=native.phase(state,node,"check",fd,**options)
    product_identity=native.checked_receipt(check,node)
    seal(native.HERE/"CONTROL_VERIFIED.json",{"structure":"full","numeric":"prespecified_sample",
         "receipt":ref(check),"output_identity":product_identity,"task_identity":node["identity"]})


def run_child(role, root, version, lease):
    if role=="month":
        argv=[sys.executable,"-B",str(SCRIPT),"child-month",str(root),str(lease)]
    else:
        repo=root/"runtime/scheduler_v2/pipeline.py"
        home=root/role
        argv=[sys.executable,"-B",str(repo),"--config",str(home/"config.json"),"--policy",str(home/"policy.json"),"run"]
        if inherited_mode(version):
            argv+=["--production-lease-fd",str(lease),"--production-lease-path",str(root/"synthetic-production.lock")]
    with (root/role/"native.log").open("xb") as log:
        return subprocess.Popen(argv,start_new_session=True,stdin=subprocess.DEVNULL,
                                stdout=log,stderr=subprocess.STDOUT,pass_fds=(lease,))


def observed(root,children,roles):
    until=time.monotonic()+12
    markers={r:root/r/"outputs"/SCOPE[r]/"observed_compute.json" for r in roles}
    while not all(path.is_file() for path in markers.values()):
        for role in roles:
            require(children[role].poll() is None,(root/role/"native.log").read_text())
        require(time.monotonic()<until,"SYNTHETIC_NATIVE_START_TIMEOUT")
        time.sleep(.025)
    return {r:doc(p) for r,p in markers.items()}


def release_job(root,role):
    p=root/role/"FIXTURE_RELEASE"
    if not p.exists():
        p.touch()


def phase_proofs(root):
    summary={}
    for role in SCOPE:
        attempts=root/role/"state/attempts"/SCOPE[role]
        a=doc(attempts/"compute-001/exit.json")
        b=doc(attempts/"check-001/exit.json")
        receipt=doc(attempts/"check-001/receipt.json")
        done=doc(root/role/"outputs"/SCOPE[role]/"computed_at.json")
        checked_leaf=doc(attempts/"check-001/observed_check.json")
        require(a["native_exit"]==a["supervisor_exit"]==b["native_exit"]==b["supervisor_exit"]==0
                and receipt["status"]=="passed" and receipt["complete"] is True
                and b["adapter_pid"]==checked_leaf["pid"],"Native exit and independent fixture check must pass")
        summary[role]={"synthetic_task_id":SCOPE[role],"synthetic_task_identity":receipt["task_identity"],
            "compute_exit":a,"check_exit":b,"observed_check":checked_leaf,
            "production_finished_ns":done["finished_ns"],"coverage":receipt["observed"]["counts"],
            "private_sqlite":(root/role/"state/pipeline.sqlite3").is_file()}
    require(summary["month"]["private_sqlite"] is False and summary["daily"]["private_sqlite"] is True,
            "Standalone monthly and scheduler daily state must remain separate")
    return summary


def archive_native(root, destination):
    destination.mkdir()
    evidence=[]
    for role in SCOPE:
        place=root/role
        attempts=place/"state/attempts"/SCOPE[role]
        output=place/"outputs"/SCOPE[role]
        proof_files=[place/"native.log",output/"observed_compute.json",output/"computed_at.json"]
        for phase in ("compute-001","check-001"):
            proof_files.extend(sorted((attempts/phase).glob("*.json")))
        if role=="month":
            proof_files.append(place/"control/CONTROL_VERIFIED.json")
        for source in proof_files:
            target=destination/source.relative_to(root)
            target.parent.mkdir(parents=True,exist_ok=True)
            shutil.copyfile(source,target)
            original,copy=ref(source),ref(target)
            require(original["sha256"]==copy["sha256"],"ARCHIVED_NATIVE_PROOF_CHANGED")
            evidence.append({"native_path":original["path"],"archived":copy})
    return evidence


def experiment(version, manifest_sha, report):
    require(version in {"legacy-serial","candidate-serial-old-core","candidate-serial-new-core","inherited-pair"},
            "EXPLICIT_VERSION_REQUIRED")
    require(ref(CATALOG)["sha256"]==manifest_sha,"UNAPPROVED_VERSION_CATALOG")
    select=doc(CATALOG)
    require(select["kind"]=="MONTH13_UNDEPLOYED_RELEASE_CANDIDATE","CANDIDATE_CATALOG_REQUIRED")
    require(report.parent==HERE and report.name.startswith("SANDBOX_"),"SANDBOX_REPORT_PATH_REQUIRED")
    archive=report.with_suffix(".native")
    require(not report.exists() and not archive.exists(),"USE_NEW_SANDBOX_REPORT_NAME")
    with TemporaryDirectory(prefix="monthly-daily-integration-") as tmp:
        root=Path(tmp).resolve()
        snap=configure(root,version,select)
        lease_path=root/"synthetic-production.lock"
        children={}
        starts={}
        with lease_path.open("rb") as lease:
            fcntl.flock(lease,fcntl.LOCK_EX)
            try:
                sequences=[tuple(SCOPE)] if inherited_mode(version) else [(r,) for r in SCOPE]
                waiting_proofs=[]
                for roles in sequences:
                    for role in roles:
                        children[role]=run_child(role,root,version,lease.fileno())
                    starts.update(observed(root,children,roles))
                    gate_at=time.monotonic_ns()
                    block=outsider(lease_path)
                    private={role:outsider(root/role/"state/scheduler.lock") for role in roles}
                    require(block=="DENIED","OTHER_PRODUCER_ENTERED_HELD_LEASE")
                    require(all(e=="DENIED" for e in private.values()),"ACTIVE_PRIVATE_LEASE_NOT_HELD")
                    waiting_proofs.append({"roles":roles,"simultaneously_alive_at_ns":gate_at,"outside_probe":block,
                                          "private_probes":private,
                                          "waited_pids":{r:children[r].pid for r in roles}})
                    for role in roles:
                        release_job(root,role)
                    for role in roles:
                        proc=children[role]
                        require(proc.wait(timeout=15)==0,(root/role/"native.log").read_text())
                summary=phase_proofs(root)
                held_after_work=outsider(lease_path)
                require(held_after_work=="DENIED","PARENT_LEASE_ENDED_BEFORE_NATIVE_READBACK")
            finally:
                for role,process in children.items():
                    if process.poll() is None:
                        release_job(root,role)
                        process.terminate()
                        process.wait(timeout=15)
        free_after_close=outsider(lease_path)
        require(free_after_close=="ACQUIRED","PARENT_LEASE_STILL_OPEN_AFTER_COMPLETION")
        private_free={role:outsider(root/role/"state/scheduler.lock") for role in SCOPE}
        require(all(e=="ACQUIRED" for e in private_free.values()),"PRIVATE_LEASE_STILL_OPEN_AFTER_COMPLETION")
        pair=inherited_mode(version)
        expected={"month":{"production","private"} if pair else {"production"},
                  "daily":{"production","private"} if pair else {"private"}}
        for role,val in summary.items():
            require(set(starts[role]["descriptors"])==expected[role]
                     and set(val["observed_check"]["descriptors"])==expected[role],"NATIVE_DESCRIPTOR_CHAIN_CHANGED")
        first=max(r["started_ns"] for r in starts.values())
        last=min(r["production_finished_ns"] for r in summary.values())
        require((last>first)==pair,"ACTUAL_PRODUCTION_OVERLAP_DIFFERS_FROM_SELECTED_MODE")
        result={"status":"PASS_SYNTHETIC_INTEGRATION","chosen_version":version,
                "version_catalog":ref(CATALOG),"runtime_snapshot":snap,
                "actual_compute_starts":starts,"computed_overlap_seconds":max(0,last-first)/1e9,
                "at_gate":waiting_proofs,"held_after_native_readback":held_after_work,"available_after_close":free_after_close,
                "private_available_after_close":private_free,"native_readback":summary,
                "native_artifacts":archive_native(root,archive),
                "only_generated_synthetic_jobs":True,"real_production_lock_opened":False,
                "actual_formal_state_written":False}
    seal(report,result)
    print(json.dumps({"status":result["status"],"version":version,"report":ref(report)},ensure_ascii=False))


if __name__=="__main__":
    action,*args=sys.argv[1:]
    if action=="child-month":
        path,fd,*options=args
        child_month(Path(path),int(fd),Path(options[0]) if options else None,
                    int(options[1]) if len(options)>1 else 1,options[2] if len(options)>2 else "fresh",
                    len(options)>3 and options[3]=="private-only")
    else:
        need_count=len(args)==2
        require(need_count,"Use MODE CATALOG_SHA_REPORT_PIN OUTPUT_JSON")
        experiment(action,args[0],Path(args[1]).resolve())
