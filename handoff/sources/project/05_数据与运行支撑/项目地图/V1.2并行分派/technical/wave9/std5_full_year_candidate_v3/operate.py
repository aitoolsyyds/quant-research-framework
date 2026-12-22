"""Use the original scheduler and an inherited coordinator lease for V3."""
import fcntl
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from uuid import uuid4

from common import *
from native import activate_slot, admission

CLASSES = {
    "production": dict(lane="production",rss_bytes=1<<30,threads=2,output_bytes=256<<20),
    "comparison": dict(lane="comparison",rss_bytes=1<<30,threads=2,output_bytes=256<<20),
}
TIMEOUT = 7200
FIXTURE_CONFIG = HERE / "FIXTURE_CONFIG.json"
FIXTURE_POLICY = HERE / "FIXTURE_POLICY.json"


def worker(role):
    return [str(PY),"-B","-u",str(HERE/"native.py"),role,str(REQUEST),pin(REQUEST)["sha256"],str(NATIVE),str(LIVE)]


def documents(fixture=False):
    package = read(PACKAGE)
    for ref in package["pins"]:
        match(ref)
    root,task,out,mode = ((HERE/"fixture_state",FIXTURE_TASK,REHEARSAL,"reuse_only") if fixture
                          else (STATE,TASK,LIVE,"checkpoint"))
    run,check = ([],worker("fixture")) if fixture else (worker("compute"),worker("check"))
    entries = []
    for role,argv in (("compute",run),("check",check)):
        if not argv:
            continue
        limits = dict(rss_bytes=1<<30,threads=2,output_bytes=256<<20,timeout_seconds=TIMEOUT)
        row = dict(role=role,argv_prefix=argv[:4],tail_regex=[re.escape(x) for x in argv[4:]],cwd=str(ROOT),
                   pins=[pin(PY),*package["pins"]],limits=limits,checkpoint_safe=role=="compute",
                   output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1")
        if role=="compute":
            row["output_args"]=[4]
        entries.append(row)
    resources=dict(production_slots=1,comparison_slots=1,min_free_disk_bytes=8<<30,memory_budget_bytes=2<<30,
                   classes=CLASSES,log_bytes=2<<20)
    inputs=[pin(p) for p in (REQUEST,RELEASE,EXPECTED,PACKAGE)]
    info=dict(id=task,family="PRICE265",dependencies=[],command=run,check_command=check,cwd=str(ROOT),inputs=inputs,
              outputs=[str(out)],resume_policy=mode,resource_class="production",check_resource_class="comparison",
              timeout_seconds=TIMEOUT,max_attempts=1)
    config = FIXTURE_CONFIG if fixture else CONFIG
    policy = FIXTURE_POLICY if fixture else POLICY
    conf = write(config,STAGE | dict(resource_limits=resources,tasks=[info],
                 scope=dict(native=NATIVE,version=VERSION,keys=79632,blocks=63,formal_credit=0,fixture_only=fixture)))
    pol = write(policy,STAGE | dict(state_dir=str(root),output_roots=[str(OUTPUTS)],entries=entries))
    return dict(config=conf,policy=pol)


def command(config,policy,mode):
    return [str(PY),"-B","-u",str(SCHEDULER),"--config",str(config),"--policy",str(policy),mode]


def persist_active(sha, launcher_start):
    source = SLOTS/(sha+".json")
    record=dict(sha256=sha,launcher_pid=os.getpid(),launcher_start=launcher_start)
    active=HERE/(".active-"+uuid4().hex)
    write(active,record)
    os.replace(active,ACTIVE)
    return pin(source)


def start(slot_sha, lease_fd):
    from scheduler_paths import inherited_production_lease, process_identity

    # This path is called only after coordinator-issued exact authority and a held, passed descriptor.
    _,release,_,_=admission(REQUEST,pin(REQUEST)["sha256"],str(NATIVE),LIVE)
    closing = activate_slot(slot_sha,release)
    need((closing-now()).total_seconds()>=CHECK_ALLOWANCE+STOP_BUFFER,"INSUFFICIENT_SLOT_TO_ADMIT")
    with (HERE/"launcher.owner").open("a") as owner:
        fcntl.flock(owner,fcntl.LOCK_EX|fcntl.LOCK_NB)
        inherited_production_lease(lease_fd,LOCK,STATE)
        slot_pin = persist_active(slot_sha,process_identity(os.getpid())[1])
        launch_mode = "resume" if (STATE/"pipeline.sqlite3").exists() else "run"
        argv = command(CONFIG,POLICY,launch_mode)+["--production-lease-fd",str(lease_fd),"--production-lease-path",str(LOCK)]
        records=HERE/"invocations"
        records.mkdir(exist_ok=True)
        folder=records/uuid4().hex
        folder.mkdir()
        stopping=False
        def request_stop(_sig,_frame):
            nonlocal stopping
            stopping=True
        handlers={sig:signal.signal(sig,request_stop) for sig in (signal.SIGINT,signal.SIGTERM,signal.SIGHUP)}
        try:
            # Child supplies the original scheduler owner and passes its lease on to every supervisor.
            with (folder/"native.stdout").open("xb") as log:
                proc=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,pass_fds=(lease_fd,owner.fileno()))
                write(folder/"LAUNCH.json",dict(slot=slot_pin,argv=argv,launcher=os.getpid(),scheduler=proc.pid,
                                               started=now().isoformat(),lock=file_id(LOCK)))
                signaled=False
                while proc.poll() is None:
                    if not signaled and (stopping or (closing-now()).total_seconds()<=STOP_BUFFER):
                        proc.terminate()
                        signaled=True
                    time.sleep(0.1)
            report=write(folder/"WAIT.json",dict(pid=proc.pid,exit=proc.returncode,release_requested=signaled,
                at=now().isoformat(),output=pin(folder/"native.stdout"),
                scheduler_state=pin(STATE/"status.json") if (STATE/"status.json").is_file() else None))
            print(encoded(report).decode(),flush=True)
            return proc.returncode
        finally:
            for sig,handler in handlers.items():
                signal.signal(sig,handler)


def main():
    args=sys.argv[1:]
    if args==["build-controls"]:
        print(encoded(dict(live=documents(),fixture=documents(fixture=True))).decode())
    elif args==["plan"]:
        return subprocess.run(command(CONFIG,POLICY,"plan"),check=False).returncode
    elif len(args)==3 and args[0]=="run-authorized":
        return start(args[1],int(args[2]))
    else:
        raise ValueError("Use build-controls, plan, or run-authorized <slot-sha256> <inherited-lock-fd>.")
    return 0


if __name__=="__main__":
    try:
        raise SystemExit(main())
    except (ValueError,KeyError,TypeError,OSError) as error:
        print("REJECTED",str(error),file=sys.stderr,flush=True)
        raise SystemExit(2)
