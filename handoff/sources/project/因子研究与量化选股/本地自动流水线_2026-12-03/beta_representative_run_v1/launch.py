"""Run one exact representative or detach its metadata-only scheduler probe."""
from argparse import ArgumentParser
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

from configure import CORE, GIB, HERE, PIPE, SUPERVISOR, pin
sys.path.insert(0, str(CORE))
from processes import process_identity, write_marker


def require(ok, message):
    if not ok:
        raise ValueError(message)


def doc(path):
    return json.loads(path.read_bytes())


def load_deployment(expected):
    path = HERE / "DEPLOYMENT.json"
    require(pin(path)["sha256"] == expected, "deployment pin mismatch")
    dep = doc(path)
    require(dep["schema_version"] == 1 and dep["stage"] == "calculation_correctness_only"
            and dep["efficacy_authorized"] is False, "wrong deployment stage")
    for item in [dep[k] for k in ("activation","policy","config","native_plan","preflight","frozen_checkpoint")]+dep["code"]:
        require(pin(Path(item["path"])) == item, "deployment member drift: "+item["path"])
    require(dep["config"]["path"] == str(HERE/"representative.json"), "the detached launcher accepts only the three-task config")
    return dep


def preflight(dep, action):
    readset = doc(Path(dep["preflight"]["path"]))
    require(not (HERE/"state").exists() and not (HERE/"outputs").exists(), "representative state or output already exists")
    require(shutil.disk_usage(HERE).free >= readset["deployment_minimum_free"], "disk below joint admission reserve")
    for task in readset["milestones"]:
        for ref in task["files"]:
            p = Path(ref["path"])
            stat = p.stat()
            observed = dict(dev=stat.st_dev, ino=stat.st_ino, size=stat.st_size,
                            mtime_ns=stat.st_mtime_ns, ctime_ns=stat.st_ctime_ns)
            require(p.resolve() == p and observed == ref["observed_stat"], "prepared member metadata drift: "+str(p))
    fiscal = doc(PIPE/"runtime/state/status.json")["resources"]
    ceilings=readset["assumed_resources"]
    require(fiscal["memory_budget_bytes"]==ceilings["global_ceiling_bytes"] and
            fiscal["reserved_rss_bytes"]<=ceilings["fiscal_production_bytes"]+ceilings["fiscal_comparison_bytes"],
            "concurrent fiscal reservations exceed planned envelope")
    return dict(action=action, prepared_file_stats=90, prepared_payload_opens=0, observed_fiscal_reserved=fiscal["reserved_rss_bytes"],
                observed_free=shutil.disk_usage(HERE).free, combined_rss_ceiling=ceilings["combined_bytes"])


def detach(mode, expected, dep):
    action, name = ("run","launch_once") if mode == "start" else ("plan","probe_once")
    folder = HERE/name
    observation = preflight(dep, action)
    folder.mkdir()
    write_marker(folder/"PREFLIGHT.json",observation)
    argv=[sys.executable,"-B","-u",str(Path(__file__).resolve()),"_supervise",expected,action]
    with (folder/"supervisor.log").open("xb") as log:
        child=subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                               start_new_session=True, close_fds=True, cwd=HERE)
    entry=dict(supervisor_pid=child.pid, action=action, argv=argv, output=str(folder))
    write_marker(folder/"LAUNCH.json",entry)
    print(json.dumps(entry,ensure_ascii=False),flush=True)


def supervise(expected, action, dep):
    require(os.getsid(0)==os.getpid(), "supervisor requires an independent native session")
    require(action in ("run","plan"), "unsupported child command")
    folder=HERE/("launch_once" if action=="run" else "probe_once")
    # Reuse the checked project's launch and actual wait proof for the scheduler child.
    sys.path.insert(0,str(SUPERVISOR))
    from real_world import NativeChild
    sys.path.pop(0)
    argv=[sys.executable,"-B","-u",str(CORE/"pipeline.py"),"--config",dep["config"]["path"],
          "--policy",dep["policy"]["path"],action]
    result=dict(action=action, supervisor_pid=os.getpid(), supervisor_sid=os.getsid(0), native_exit=None)
    child=None
    try:
        preflight(dep,action)
        child=NativeChild(argv,folder/"scheduler.log",process_identity)
        result["scheduler"]=child.identity
        write_marker(folder/"SCHEDULER_LAUNCHED.json",dict(identity=child.identity,argv=argv))
        result["native_exit"]=child.wait(time.monotonic()+(10920 if action=="run" else 45))
    except (OSError,ValueError,subprocess.SubprocessError) as e:
        result["error"]=str(e)
        if child is not None:
            if child.child.poll() is None:
                owner=child.identity
                if process_identity(owner["pid"])==(owner["pgid"],owner["start_identity"]):
                    child.child.terminate()
                    try:
                        child.child.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        result["requires_native_reconciliation"]=True
            result["native_exit"]=child.child.poll()
    finally:
        write_marker(folder/"WAIT.json",result)
    if "error" in result or result["native_exit"] is None:
        return 1
    code=result["native_exit"]
    return code if code>=0 else 128-code


def main():
    parser=ArgumentParser()
    parser.add_argument("action",choices=("preflight","probe-detached","start","_supervise"))
    parser.add_argument("deployment_sha256")
    parser.add_argument("child_action",nargs="?",choices=("plan","run"))
    args=parser.parse_args()
    dep=load_deployment(args.deployment_sha256)
    if args.action=="_supervise":
        return supervise(args.deployment_sha256,args.child_action,dep)
    require(args.child_action is None,"unexpected child arguments")
    if args.action=="preflight":
        print(json.dumps(preflight(dep,"plan")))
    else:
        detach(args.action,args.deployment_sha256,dep)
    return 0


if __name__=="__main__":
    raise SystemExit(main())
