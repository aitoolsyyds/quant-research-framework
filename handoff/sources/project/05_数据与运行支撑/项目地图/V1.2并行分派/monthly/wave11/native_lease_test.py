"""Test the candidate's real scheduler CLI, process tree, and recovery on synthetic plans."""
from datetime import datetime, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import runpy
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

HERE = Path(__file__).resolve().parent
CORE = HERE/"sandbox/scheduler_v2"
FIXTURES = HERE/"sandbox/validation"
sys.path[:0] = [str(CORE), str(FIXTURES)]
from processes import group_rss, process_identity

Case = runpy.run_path(str(FIXTURES/"acceptance.py"))["Case"]
Case.argv.__globals__["PIPELINE"] = CORE/"pipeline.py"
FIXTURE_MARKER = "SYNTHETIC_NATIVE_LEASE_ONLY"


def need(ok, msg):
    if not ok:
        raise RuntimeError(msg)


def read(p):
    return json.loads(p.read_bytes())


def write(p, row):
    with p.open("x") as f:
        json.dump(row, f, indent=2)
        f.write("\n")


def wait_for(test, label, seconds=12):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        found = test()
        if found:
            return found
        time.sleep(0.025)
    raise TimeoutError(label)


def proof_path(root):
    return root / "synthetic-v12.lock"


def lease_args(fd, path):
    return ["--production-lease-fd", str(fd), "--production-lease-path", str(path)]


def independent_contender(path):
    with path.open("rb") as probe:
        try:
            fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return "BLOCKED"
        return "ACQUIRED"


def file_identity(p):
    st = p.stat()
    return [st.st_dev, st.st_ino]


def cmd(case, action):
    return case.argv(action)


ADAPTER_HOOK = '''
def lease_probe(output, leaf_role):
    fixtures = json.loads((output.parents[1] / "input.json").read_bytes())
    private = Path(fixtures["private"])
    paths = {"private": private}
    if fixtures["global"] is not None:
        paths["production"] = Path(fixtures["global"])
    identities = {name:(p.stat().st_dev,p.stat().st_ino) for name,p in paths.items()}
    hits = {}
    for fd in range(3, 128):
        try:
            s = os.fstat(fd)
        except OSError:
            continue
        for name, expected in identities.items():
            if expected == (s.st_dev, s.st_ino):
                hits[name] = {"fd":fd, "device":s.st_dev, "inode":s.st_ino}
    if hits.keys() != paths.keys():
        raise RuntimeError(f"WRITER_MISSING_EXPECTED_DESCRIPTORS {hits!r}")
    root = output if leaf_role == "compute" else Path(os.environ["PIPELINE_RECEIPT"]).parent
    exclusive_json(root/f"lease_{leaf_role}_{ATTEMPT}.json",{
        "pid":os.getpid(), "parent":os.getppid(), "pgid":os.getpgid(0), "descriptors":hits,
        "worker_start_monotonic_ns":time.monotonic_ns(),
        "phase":leaf_role,"attempt":ATTEMPT,"mode":os.environ["PIPELINE_RUN_MODE"],
    })
'''


def setup(root, name, shared):
    p = root/name
    p.mkdir()
    case = Case(p)
    case.input.write_text(json.dumps({
        "synthetic": True, "private":str(case.state/"scheduler.lock"),
        "global":str(shared) if shared is not None else None,
    }))
    text = case.worker.read_text()
    text = text.replace("\ndef compute(output, mode):",ADAPTER_HOOK+"\n\ndef compute(output, mode):",1)
    text = text.replace('    if mode == "resumable":','''    if mode == "lease_gate":
        lease_probe(output, "compute")
        part = output / "CHECKPOINT.json"
        if ATTEMPT == "1":
            exclusive_json(part, {"synthetic_value":73})
        elif json.loads(part.read_bytes()) != {"synthetic_value":73}:
            raise RuntimeError("ORIGINAL_CHECKPOINT_CHANGED")
        until = time.monotonic() + 20
        while not (output.parents[1] / "RELEASE_GATE").is_file():
            if time.monotonic() >= until:
                raise TimeoutError("SYNTHETIC_WRITER_GATE")
            time.sleep(0.025)
    elif mode == "resumable":''',1)
    text = text.replace("    build_check(output)\n    return 0","    lease_probe(output, \"check\")\n    build_check(output)\n    return 0",1)
    case.worker.write_text(text)
    case.add_registry()
    case.policy["entries"][0]["tail_regex"][2] += "|lease_gate"
    out,_=case.add(name,mode="lease_gate",resume="checkpoint",timeout=30)
    case.save()
    return case,out


def scheduler_argv(root, name, action):
    r=root/name
    return [sys.executable,"-B",str(CORE/"pipeline.py"),"--config",str(r/"config.json"),
            "--policy",str(r/"policy.json"),action]


def record_exit(path, argv, rc, out, err):
    result = {"argv":argv,"exit":rc,"stdout":out,"stderr":err}
    write(path,result)
    return result


def broker(root):
    need((root/FIXTURE_MARKER).is_file() and root.name.startswith("native-lease-test-"),"Synthetic broker root required")
    with proof_path(root).open("rb") as lease:
        fd=lease.fileno()
        fcntl.flock(fd,fcntl.LOCK_EX)
        children={}
        try:
            for name in ("month","daily"):
                argv=scheduler_argv(root,name,"run")+lease_args(fd,proof_path(root))
                proc=subprocess.Popen(argv,pass_fds=(fd,),start_new_session=True,
                                      stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
                children[name]=(proc,argv)
            write(root/"broker_started.json",{"pid":os.getpid(),"descriptor":fd,
                        "schedulers":{name:p.pid for name,(p,_) in children.items()}})
            pending=set(children)
            while pending:
                for name in list(pending):
                    p,argv=children[name]
                    if p.poll() is not None:
                        stdout,stderr=p.communicate()
                        record_exit(root/f"{name}_scheduler_exit.json",argv,p.returncode,stdout,stderr)
                        pending.remove(name)
                time.sleep(0.025)
        finally:
            for p,_ in children.values():
                if p.poll() is None:
                    p.kill()
                    p.communicate()


def connected(case, out, worker_name):
    attempt=case.state/"attempts"/worker_name/"compute-001"
    leaf=out/"lease_compute_1.json"
    generation=attempt/"adapter_launched.json"
    wait_for(lambda: leaf.exists() and generation.exists() and (out/"CHECKPOINT.json").exists(),
             f"{worker_name} writer and native launch")
    writer=read(leaf)
    launch=read(generation)
    need(writer["pid"]==launch["adapter_pid"] and writer["parent"]==launch["pid"] and writer["pgid"]==launch["pgid"],
         "Child identity does not match the original scheduler launch record")
    desc=writer["descriptors"]
    need([desc["private"]["device"],desc["private"]["inode"]]==file_identity(case.state/"scheduler.lock"),
         "Adapter private descriptor does not match the actual state")
    return writer,launch


def kill_identity(pid, expected, name):
    need(process_identity(pid)==tuple(expected),f"{name} process identity drift")
    os.kill(pid,signal.SIGKILL)
    wait_for(lambda: process_identity(pid) is None, f"{name} did not exit")
    return {"role":name,"pid":pid,"signal":"SIGKILL","verified_process_identity":expected,"confirmed_gone":True}


def state_facts(case,name):
    row=case.rows()[name]
    return {k:row[k] for k in ("state","phase","compute_attempts","check_attempts","result_identity","receipt")}


def obstruction_tests(root):
    cases = dict.fromkeys(("unlocked","wrong_inode","separate_descriptor","missing_path","run_only"))
    for name in cases:
        c,_=setup(root,"reject_"+name,None)
        lock=proof_path(root)
        other=root/"other-synthetic.lock"
        other.touch(exist_ok=True)
        with lock.open("rb") as holder, lock.open("rb") as fresh, other.open("rb") as wrong:
            if name!="unlocked":
                fcntl.flock(holder,fcntl.LOCK_EX|fcntl.LOCK_NB)
            choice={"unlocked":(holder,lock,"PRODUCTION_LEASE_WAS_NOT_HELD"),
                    "wrong_inode":(wrong,lock,"PRODUCTION_LEASE_FILE_IDENTITY"),
                    "separate_descriptor":(fresh,lock,"PRODUCTION_LEASE_NOT_OWNED_BY_DESCRIPTOR"),
                    "missing_path":(holder,None,"PRODUCTION_LEASE_ARGUMENTS"),
                    "run_only":(holder,lock,"PRODUCTION_LEASE_ARGUMENTS")}
            f,path,marker=choice[name]
            args=cmd(c,"status" if name=="run_only" else "run")
            args+=lease_args(f.fileno(),path) if path else ["--production-lease-fd",str(f.fileno())]
            p=subprocess.run(args,pass_fds=(f.fileno(),),capture_output=True,text=True,timeout=10)
            need(p.returncode==2 and marker in p.stdout and not c.state.exists(),
                 f"Bad input {name} reached scheduler state: {p.stdout} {p.stderr}")
            cases[name]={"native_cli_exit":p.returncode,"diagnostic":json.loads(p.stdout)["reason"],
                         "sqlite_or_scheduler_lock_created":False}
    return cases


def legacy(root):
    c,out=setup(root,"legacy",None)
    (c.root/"RELEASE_GATE").touch(exist_ok=False)
    p=c.call("run")
    need(p.returncode==0 and state_facts(c,"legacy")["state"]=="passed",p.stdout+p.stderr)
    writer,launch=connected(c,out,"legacy")
    check=c.state/"attempts/legacy/check-001/lease_check_1.json"
    need("production_lease" not in launch and set(writer["descriptors"])=={"private"}
         and set(read(check)["descriptors"])=={"private"},"Ordinary invocation changed")
    return {"cli_exit":p.returncode,"compute":writer,"check":read(check),"state":state_facts(c,"legacy")["state"]}


def pair(root):
    m,mo=setup(root,"month",proof_path(root))
    d,do=setup(root,"daily",proof_path(root))
    parent=subprocess.Popen([sys.executable,"-B",str(HERE/"native_lease_test.py"),"broker",str(root)],
                            start_new_session=True)
    clean=[]
    try:
        gate=root/"broker_started.json"
        wait_for(gate.exists,"Common synthetic lease owner")
        started=read(gate)
        need(started["pid"]==parent.pid,"Broker PID mismatch")
        mi,ml=connected(m,mo,"month")
        clean.extend(((mi["pid"],(ml["pgid"],ml["adapter_start_identity"])),
                      (ml["pid"],(ml["pgid"],ml["start_identity"]))))
        di,dl=connected(d,do,"daily")
        clean.extend(((di["pid"],(dl["pgid"],dl["adapter_start_identity"])),
                      (dl["pid"],(dl["pgid"],dl["start_identity"]))))
        daily_scheduler=started["schedulers"]["daily"]
        connection={label:{role:identity for role,identity in p["descriptors"].items()}
                    for label,p in (("month",mi),("daily",di))}
        for adapter,native in ((mi,ml),(di,dl)):
            lease=adapter["descriptors"]["production"]
            need([lease["device"],lease["inode"]]==file_identity(proof_path(root)) and
                 lease==native["production_lease"] and lease["fd"]==started["descriptor"],
                 "Production descriptor did not survive both native subprocess calls")
        owner_identity=process_identity(daily_scheduler)
        worker_identity=(dl["pgid"],dl["start_identity"])
        writer_identity=(dl["pgid"],dl["adapter_start_identity"])
        need(owner_identity and process_identity(di["pid"])==writer_identity,"Actual production chain identity drift")
        groups=group_rss()
        memory={str(i):groups[i] for i in (mi["pgid"],di["pgid"])}
        overlap_sample=time.monotonic_ns()
        need(min(memory.values())>0 and independent_contender(proof_path(root))=="BLOCKED",
             "Both real workers must overlap and deny outside flock")
        (m.root/"RELEASE_GATE").touch(exist_ok=False)
        m_exit=root/"month_scheduler_exit.json"
        wait_for(m_exit.exists,"Monthly native producer and independent check did not finish")
        markdown=read(m_exit)
        need(markdown["exit"]==0 and state_facts(m,"month")["state"]=="passed","Monthly worker did not pass")
        month_check=read(m.state/"attempts/month/check-001/lease_check_1.json")
        need(set(month_check["descriptors"])=={"private","production"} and
             process_identity(di["pid"])==writer_identity,"Expected month check and daily writer overlap")
        before=sha256((do/"CHECKPOINT.json").read_bytes()).hexdigest()
        parent.kill()
        need(parent.wait(timeout=5)==-signal.SIGKILL,"Synthetic broker was not actually killed")
        locks={"broker_killed":independent_contender(proof_path(root))}
        killed=[{"role":"shared_lease_parent","pid":parent.pid,"native_wait_exit":parent.returncode,"signal":"SIGKILL"}]
        killed.append(kill_identity(daily_scheduler,owner_identity,"original_pipeline"))
        locks["pipeline_killed"]=independent_contender(proof_path(root))
        killed.append(kill_identity(dl["pid"],worker_identity,"original_worker_supervisor"))
        need(process_identity(di["pid"])==writer_identity,"Last native adapter must still be writing-capable")
        locks["adapter_only_global"]=independent_contender(proof_path(root))
        locks["adapter_only_private"]=independent_contender(d.state/"scheduler.lock")
        open_files=subprocess.check_output(["/usr/sbin/lsof","-a","-p",str(di["pid"]),"-Fnf"],text=True)
        leaf_fds={}
        current_fd=None
        for entry in open_files.splitlines():
            if entry.startswith("f"):
                current_fd=entry[1:]
            if entry.startswith("n") and entry[1:] in {str(proof_path(root)),str(d.state/"scheduler.lock")}:
                leaf_fds[entry[1:]]=current_fd
        need(leaf_fds=={str(proof_path(root)):str(di["descriptors"]["production"]["fd"]),
                        str(d.state/"scheduler.lock"):str(di["descriptors"]["private"]["fd"])},
             "External observer did not find both descriptors in the last native writer")
        need(set(locks.values())=={"BLOCKED"},"Outside contention was admitted before native writer exit")
        killed.append(kill_identity(di["pid"],writer_identity,"original_adapter_writer"))
        locks["adapter_gone_global"]=independent_contender(proof_path(root))
        locks["adapter_gone_private"]=independent_contender(d.state/"scheduler.lock")
        need(locks["adapter_gone_global"]==locks["adapter_gone_private"]=="ACQUIRED",
             "A lock leaked after last writer exit")
        recover=d.call("recover")
        reconciliation=json.loads(recover.stdout)
        recovered=state_facts(d,"daily")
        need(recover.returncode==0 and reconciliation["status"]=="OWNED_ORPHANS_RECONCILED_PAUSED"
             and recovered["state"]=="interrupted","Original recover did not preserve an interrupted checkpoint")
        (d.root/"RELEASE_GATE").touch(exist_ok=False)
        with proof_path(root).open("rb") as restart_lease:
            fcntl.flock(restart_lease,fcntl.LOCK_EX)
            argv=cmd(d,"resume")+lease_args(restart_lease.fileno(),proof_path(root))
            final=subprocess.run(argv,pass_fds=(restart_lease.fileno(),),capture_output=True,text=True,timeout=15)
        after=state_facts(d,"daily")
        need(final.returncode==0 and after["state"]=="passed" and after["compute_attempts"]==2
             and after["check_attempts"]==1 and sha256((do/"CHECKPOINT.json").read_bytes()).hexdigest()==before,
             "Original resume did not reuse and keep the checkpoint")
        restarted=read(do/"lease_compute_2.json")
        checked=read(d.state/"attempts/daily/check-001/lease_check_1.json")
        need(restarted["mode"]=="checkpoint" and set(restarted["descriptors"])=={"private","production"}
             and set(checked["descriptors"])=={"private","production"},"Resumed roles do not retain both leases")
        return {
            "roots":{"month":str(m.root),"daily":str(d.root)},"started":started,
            "native_adapter_start":{"month":ml,"daily":dl},"native_adapter_descriptors":connection,
            "concurrent_rss_sample_bytes":memory,"concurrent_sample_monotonic_ns":overlap_sample,
            "monthly_real_completion":markdown,"monthly_native_check_descriptors":month_check,
            "actual_sigkill_chain":killed,"outside_lock_competitions":locks,
            "last_writer_external_descriptor_readback":leaf_fds,
            "original_recover_exit":recover.returncode,"original_recover_result":reconciliation,
            "recovered_scheduler_state":recovered,"original_resume_exit":final.returncode,
            "daily_final_scheduler_state":after,"daily_resumed_adapter":restarted,
            "daily_native_check_descriptors":checked,"protected_checkpoint_sha256":before,
            "first_orphan_no_native_exit_fabricated":not (d.state/"attempts/daily/compute-001/exit.json").exists(),
        }
    finally:
        if parent.poll() is None:
            parent.kill()
            parent.wait()
        for pid, expected in clean:
            if process_identity(pid)==expected:
                os.kill(pid,signal.SIGKILL)


def main(output):
    need(output.parent==HERE and output.name.startswith("NATIVE_"),"Sandbox receipt location")
    with TemporaryDirectory(prefix="native-lease-test-") as t:
        root=Path(t).resolve()
        write(root/FIXTURE_MARKER,{"approved_synthetic_only":True})
        proof_path(root).touch(exist_ok=False)
        result={"status":"PASS","synthetic_only":True,"production_lock_opened":False,
                "rejections":obstruction_tests(root),"no_option_legacy":legacy(root),
                "pair_crash_resume":pair(root)}
    write(output,result)
    print(json.dumps({"status":"PASS","test_receipt":str(output),
                      "sha256":sha256(output.read_bytes()).hexdigest()},ensure_ascii=False))


if __name__=="__main__":
    action,arg=sys.argv[1:]
    if action=="broker":
        broker(Path(arg))
    else:
        need(action=="run","Use run followed by a new NATIVE_*.json receipt path")
        main(Path(arg).resolve())
