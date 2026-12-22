"""Exercise the installed native commands only for isolated synthetic controller fixtures."""
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from pair_parent import (PY, checked, load_release, need, pin, read, runtime, seal, synthetic_data)


def main():
    role, root_arg, raw=sys.argv[1:]
    root=Path(root_arg)
    fixture_root,fixture,lock=synthetic_data(root/"FIXTURE.json")
    need(fixture_root==root,"SYNTHETIC_OWNER_PATH")
    release,_=load_release(fixture["release_sha256"])
    native,identity,_=runtime(release["installed"])
    from pipeline import inherited_production_lease
    fd=inherited_production_lease(int(raw),lock,root/"outside_shared_state")
    if role=="prepare":
        if fixture["case"]=="prepare_failure":
            return 19
        if fixture["case"]=="prepare_timeout":
            time.sleep(10)
        result={}
        for name in ("month","daily"):
            owner=root/name
            argv=[str(PY),"-B",release["installed"]["scheduler"]["path"],"--config",str(owner/"config.json"),
                  "--policy",str(owner/"policy.json"),"plan"]
            proc=subprocess.run(argv,capture_output=True,text=True,timeout=8)
            need(proc.returncode==0,proc.stdout or proc.stderr)
            report=json.loads(proc.stdout)
            need(report["dry_run"] and not (owner/"state").exists(),"SYNTHETIC_PLAN_CHANGED_STATE")
            result[name],=report["tasks"]
        doc={"synthesis":"WAVE17_SYNTHETIC","producer_pid":os.getpid(),"shared_fd":fd,"tasks":result}
        seal(root/"FINAL_SYNTHETIC_PLAN.json",doc)
        print(json.dumps(doc))
        return 0

    prepared=read(root/"FINAL_SYNTHETIC_PLAN.json")
    need(role in ("month","daily") and prepared["shared_fd"]==fd,"SYNTHETIC_PREPARE_BEFORE_COMPUTE")
    owner=root/role
    config,policy=(owner/path for path in ("config.json","policy.json"))
    need(read(config)["scope"]=={"origin":"SYNTHETIC"} and read(policy)["state_dir"]==str(owner/"state"),
         "SYNTHETIC_TASK_SHAPE")
    if role=="daily":
        argv=[str(PY),"-B",release["installed"]["scheduler"]["path"],"--config",str(config),"--policy",str(policy),
              "run","--production-lease-fd",str(fd),"--production-lease-path",str(lock)]
        os.set_inheritable(fd,True)
        os.execv(str(PY),argv)
    state,_,nodes,_=native.load_plan(config,policy,verify_inputs=True)
    node,=nodes.values()
    need(node["identity"]==prepared["tasks"][role]["identity"] and not state.exists(),"SYNTHETIC_MONTHLY_TASK_DRIFT")
    state.mkdir()
    native.HERE=owner/"standalone-control"
    native.HERE.mkdir()
    native.ID,native.ATTEMPT=node["task"]["id"],1
    for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT):
        signal.signal(sig,native.stop)
    with (state/"scheduler.lock").open("xb") as private:
        fcntl.flock(private,fcntl.LOCK_EX)
        options={"production_lease_fd":fd,"production_lease_path":lock}
        native.phase(state,node,"compute",private.fileno(),**options)
        receipt=native.phase(state,node,"check",private.fileno(),**options)
        native.checked_receipt(receipt,node)
    return 0


if __name__=="__main__":
    sys.exit(main())
