"""Coordinate one explicitly authorized monthly/daily pair with a single inherited lease."""
import argparse
from datetime import datetime, timezone
import fcntl
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parents[2]
LANES = MONTHLY.parent
ROOT = LANES.parents[2]
PY = ROOT / ".venv-qlib/bin/python"
REAL_LOCK = LANES / "v12-heavy.lock"
RELEASE = HERE / "RELEASE.json"
MONTH, DAY = "month61.33.2013", "other39-daily6.52.2023"
ISSUER = "REF_REDACTED"
DECISION = "PREPARE_DAILY52_AND_RUN_EXISTING_PAIR"
GIB = 1 << 30
SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
WAITED = "OWN_SUBPROCESS_WAIT"


class Refused(ValueError):
    pass


def need(ok, reason):
    if not ok:
        raise Refused(reason)


def now():
    return datetime.now(timezone.utc).isoformat()


def load(label, at):
    spec = importlib.util.spec_from_file_location(label, at)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def read(path):
    return json.loads(Path(path).read_bytes())


def pin(path, *, executable=False):
    p = Path(path)
    need(p.is_absolute() and (p.resolve() == p or (executable and p == PY)) and p.is_file(), f"UNBOUND_PATH {p}")
    with p.open("rb") as f:
        digest = sha256()
        length = 0
        while chunk := f.read(1 << 20):
            digest.update(chunk)
            length += len(chunk)
    return {"path":str(p), "sha256":digest.hexdigest(), "bytes":length}


def checked(ref):
    p = Path(ref["path"])
    need(pin(p) == ref, f"PIN_DRIFT {p}")
    return p


def seal(path, value):
    with path.open("x") as f:
        json.dump(value, f, ensure_ascii=False, indent=2)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return pin(path)


def runtime(package):
    entry = checked(package["entry"])
    checked(package["manifest"])
    scheduler = checked(package["scheduler"])
    need(scheduler == entry.parent / "scheduler_v2/pipeline.py", "INSTALLED_CORE_PATH_MISMATCH")
    scope = load("_wave17_verified_runtime", entry)
    core = scope.load_supervisor(package["manifest"]["sha256"], package["path_binding_sha256"])
    from processes import memory_available, process_identity
    return core, process_identity, memory_available


def real_formal():
    ctr = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
    ledger, tally = ctr/"验收记录.jsonl", ctr/"阶段进度百分比_当前.json"
    stable = pin(ledger), pin(tally)
    events = list(map(json.loads,ledger.read_bytes().splitlines()))
    axis = read(tally)
    need(stable == (pin(ledger),pin(tally)), "FORMAL_SNAPSHOT_CHANGED")
    counts = {}
    for target in ("month61.33.2012","other39-daily6.51.2023",MONTH,DAY):
        counts[target] = sum(target == e.get("task_id") or target in (e.get("slots") or []) for e in events)
    need(counts == {"month61.33.2012":1,"other39-daily6.51.2023":1,MONTH:0,DAY:0}, "FORMAL_SCOPE_OWNERSHIP")
    return {"ledger":stable[0],"progress":stable[1],"scope_events":counts,
            "monthly":axis["MONTH61_formal_axis_current"],"daily":axis["OTHER39_daily6_formal_axis_current"]}


def load_release(digest):
    ref = pin(RELEASE)
    need(ref["sha256"] == digest, "RELEASE_SHA_MISMATCH")
    release = read(RELEASE)
    need(release["schema"] == "MONTH_DAILY_PAIR_PARENT_V2_RECEIPT_CANDIDATE" and release["version_path"] == str(HERE), "RELEASE_SCHEMA")
    for source in release["source"].values():
        checked(source)
    return release,ref


def live_predecessors(row):
    for name, relative in (("technology","technical/wave8/EXECUTION_RESULT.json"),("cross26","cross26/wave6/NATIVE_RESULT.json")):
        need(Path(row[name]["path"]) == LANES/relative, "PREDECESSOR_PATH "+name)
        checked(row[name])
    tech, cross = (read(row[name]["path"]) for name in ("technology","cross26"))
    supervisor = tech["terminal_supervisor"]
    need(tech["native"] == 192451 and supervisor["source"] == WAITED and supervisor["exit_code"] == 0
         and tech["former_lease_released"] and tech["new_structurally_checked_keys"] == 79632
         and read(checked(tech["evidence"]["parent_exit"])) == supervisor, "TECH192451_TERMINAL_NOT_VERIFIED")
    need(cross["task"] == "cross26.00.2016.segment.032_040" and
         cross["status"] == "BOARD_SEGMENT_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATES_PASSED"
         and (cross["checked_keys"],cross["fixed_state_samples"]) == (15808,21), "CROSS032_040_TERMINAL_NOT_VERIFIED")
    own_pid = read(checked(cross["acquisition"]))["pid"]
    need(read(checked(cross["leaving"]))["pid"] == own_pid, "CROSS_RELEASE_IDENTITY")
    for name in ("compute","check"):
        phase = read(checked(cross[f"{name}_exit"]))
        need(phase["native_exit"] == 0 and phase["source"] == WAITED, "CROSS_NATIVE_"+name)
    return row


def real_config(release):
    pair = read(checked(release["source"]["pair_configuration"]))
    m,d = (pair["frozen_pair"][key] for key in ("monthly","daily"))
    month = read(checked(m["binding"]))
    needed = (MONTHLY/"wave16"/MONTH, ROOT/"因子研究与量化选股/V1.2全量验收/daily6_wave7_52_2023_run_001")
    need((m["scope"],d["scope"]) == (MONTH,DAY)
         and (Path(m["path"]),Path(d["board"])) == needed
         and pair["inheritance"]["exact_existing_lock_path"] == str(REAL_LOCK), "REAL_OWNER_PATH_CHANGED")
    for directory, private, output in (
        (needed[0],Path(m["state"]),Path(m["outputs"])),(needed[1],Path(d["native_state"]),Path(d["expected_outputs"]))
    ):
        need(directory.resolve() == directory and private.is_relative_to(directory) and output.is_relative_to(directory)
             and not (output.exists() or private.exists() or (directory/"VERIFIED.json").exists()),
             f"EXISTING_OR_UNSAFE_NATIVE_OWNER {directory}")
    need(m["native_task_identity"] == month["native_task_identity"], "MONTH_BINDING_DRIFT")
    checked(month["node"])
    checked(month["year_readset"])
    checked(d["policy"])
    checked(d["registration"])
    return pair,month


def authorize(job, release, release_ref, identity, wait_seconds, stop):
    pair,m = real_config(release)
    formal = real_formal()
    controller = identity(os.getpid())
    need(controller is not None, "CONTROLLER_START_IDENTITY_UNAVAILABLE")
    request = seal(job/"CONTROLLER_REQUEST.json",{
        "status":"WAITING_FOR_CONTROLLER_SLOT_NO_LOCK_OPENED","at":now(),"controller_pid":os.getpid(),
        "controller_identity":controller,"journal":str(job),"daily_board":pair["frozen_pair"]["daily"]["board"],
        "tasks":[DAY,MONTH],"pair_configuration":release["source"]["pair_configuration"],"parent_release":release_ref,
        "formal_snapshot":formal,
    })
    print(json.dumps(request,ensure_ascii=False),flush=True)
    slot_path, marker = job/"CONTROLLER_SLOT.json",job/"CONTROLLER_SLOT.sha256"
    until = time.monotonic()+wait_seconds
    while not marker.exists():
        need(not stop and time.monotonic()<until,"CONTROLLER_SLOT_NOT_SUPPLIED")
        time.sleep(.2)
    marker_ref=pin(marker)
    supplied=marker.read_text().strip()
    need(re.fullmatch(r"[0-9a-f]{64}",supplied),"CONTROLLER_SLOT_SHA_FORMAT")
    slot_ref=pin(slot_path)
    slot=read(slot_path)
    need(slot_ref["sha256"]==supplied and pin(marker)==marker_ref and pin(slot_path)==slot_ref and
         slot["issuer_chat"]==ISSUER and slot["decision"]==DECISION and slot["tasks"]==[DAY,MONTH]
         and slot["daily_board"]==pair["frozen_pair"]["daily"]["board"]
         and slot["pair_configuration"]==release["source"]["pair_configuration"] and slot["controller_request"]==request
         and slot["parent_release"]==release_ref and slot["controller_pid"]==os.getpid()
         and tuple(slot["controller_identity"])==controller,"CONTROLLER_SLOT_IDENTITY_OR_SCOPE")
    live_predecessors(slot["predecessors"])
    end_at = datetime.fromisoformat(slot["end_at"])
    start_at = datetime.fromisoformat(slot["start_at"])
    current = datetime.now(timezone.utc)
    need(start_at <= current < end_at,"CONTROLLER_SLOT_WINDOW")
    return pair,m,slot_ref,slot,time.monotonic()+(end_at-current).total_seconds()


def journal_launch(job, label, argv, fd, identity, time_limit):
    out,err=job/f"{label}.stdout",job/f"{label}.stderr"
    with out.open("xb") as o, err.open("xb") as e:
        child = subprocess.Popen(argv,cwd=ROOT,stdin=subprocess.DEVNULL,stdout=o,stderr=e,
                                 start_new_session=True,pass_fds=(fd,))
    try:
        claimed={"pid":child.pid,"argv":argv,"parent":os.getpid(),"at":now(),"process_identity":identity(child.pid),
                 "inherited_fd":fd}
        launch=seal(job/f"{label}.launch.json",claimed)
    except BaseException:
        if child.poll() is None:
            child.terminate()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait(timeout=5)
        raise
    return {"process":child,"deadline":time_limit,"launch":launch,"out":out,"err":err}


def wait_all(job, active, stop, grace):
    returned = {}
    while active:
        for label, item in list(active.items()):
            process=item["process"]
            code=process.poll()
            if code is not None:
                process.wait()
                record={
                    "source":WAITED,"pid":process.pid,"native_exit":code,"at":now(),
                    "interruption":item.get("interruption"),"escalated":item.get("escalated",False),
                    "launch":item["launch"],
                }
                try:
                    record.update(stdout=pin(item["out"]),stderr=pin(item["err"]))
                    seal(job/f"{label}.exit.json",record)
                except (ValueError,OSError) as exc:
                    record["terminal_evidence_error"]=str(exc)
                returned[label]=record
                del active[label]
                continue
            when=time.monotonic()
            if "interruption" not in item and (stop or when>=item["deadline"]):
                item["interruption"]="PARENT_SIGNAL" if stop else "LANE_TIMEOUT"
                item["kill_after"]=when+grace
                process.terminate()
            elif "kill_after" in item and when>=item["kill_after"] and not item.get("escalated"):
                item["escalated"]=True
                process.kill()
        if active:
            time.sleep(.04)
    return returned


def observed_openers(lock):
    process=subprocess.run(["lsof","-nP","-t","--",str(lock)],capture_output=True,text=True,timeout=5)
    need(process.returncode in (0,1) and not process.stderr,"LEASE_OPENER_READBACK_FAILED")
    return sorted({int(x) for x in process.stdout.splitlines() if x.isdecimal()})


def drain(lock, identity, limit):
    until=time.monotonic()+limit
    remaining=[]
    while True:
        remaining=[pid for pid in observed_openers(lock) if pid!=os.getpid()]
        if not remaining or time.monotonic()>=until:
            return {"at":now(),"other_openers":remaining,"all_other_openers_gone":not remaining,
                    "remaining_identities":{str(x):identity(x) for x in remaining}}
        time.sleep(.10)


def final_day(prep, pair, lock, fd, final):
    expected=pair["frozen_pair"]["daily"]
    board=Path(expected["board"])
    supplied=read(checked(prep["stdout"]))
    cmd=supplied.pop("inherited_scheduler_argv")
    document=read(final)
    need(supplied==document and document["task"]==DAY and document["runs_production"] is False
         and document["board"]==str(board) and document["scheduler"]==pair["installed_version"]["scheduler"],
         "DAILY_COMPLETE_PLAN_RESPONSE_NOT_BOUND")
    config=checked(document["config"])
    policy=checked(document["policy"])
    need(config==board/"config.json" and policy==board/"policy.json" and document["policy"]==expected["policy"],
         "FINAL_BOARD_PATH_CHANGED")
    native_result=read(checked(document["native_plan"]))
    native_exit=read(checked(document["native_exit"]))
    task,=native_result["tasks"]
    need(native_exit["native_exit"]==0 and native_exit["native_wait"] and native_result["dry_run"]
         and native_exit["log"]==document["native_plan"]
         and task["id"]==DAY and task["resume_policy"]=="fresh_only" and task["identity"]==document["identity"]
         and native_result["versions"]["config_sha256"]==document["config"]["sha256"]
         and native_result["versions"]["policy_sha256"]==document["policy"]["sha256"],"DAILY_FINAL_NATIVE_IDENTITY")
    for phase in ("projection","expected","producer_preflight","production_plan"):
        launch, end = document["native_preparation"][phase]
        l, e = (read(checked(p)) for p in (launch,end))
        need(e["native_exit"]==0 and e["native_wait"] and e["launch"]==launch and e["pid"]==l["pid"]
             and e["reason"] is None,"DAILY_PREPARATION_NATIVE_"+phase)
        checked(e["log"])
    wanted=[str(PY),"-B","-u",document["scheduler"]["path"],"--config",str(config),"--policy",str(policy),"run",
            "--production-lease-fd",str(fd),"--production-lease-path",str(lock)]
    need(cmd==wanted,"UNEXPECTED_DAILY_INHERITED_RUN_COMMAND")
    return wanted,document


def end_daily(pair, prepared):
    folder=Path(pair["frozen_pair"]["daily"]["native_state"])/"attempts"/DAY
    evidence={}
    for phase in ("compute","check"):
        record=folder/f"{phase}-001/exit.json"
        code=read(record)
        need(code["phase"]==phase and code["native_exit"]==code["supervisor_exit"]==0
             and code["reason"] is None and not code["reconciled_orphan"],"DAILY_PHASE_NOT_ACCEPTED "+phase)
        for item in code["proofs"].values():
            checked(item)
        evidence[phase]=pin(record)
    path=folder/"check-001/receipt.json"
    receipt=read(path)
    counts=receipt["observed"]["counts"]
    need(receipt["status"]=="passed" and receipt["complete"] is True and receipt["task_id"]==DAY
         and receipt["task_identity"]==prepared["identity"] and
         counts["structure"]=={"mode":"full","expected":71598,"checked":71598,"differences":0} and
         counts["numeric"]=={"mode":"prespecified_sample","expected":72,"checked":72,"differences":0},
         "DAILY_INDEPENDENT_B_COVERAGE")
    return {"phases":evidence,"receipt":pin(path),"identity":prepared["identity"],"coverage":counts}


def end_month(month):
    p=Path(month["owner"])/"VERIFIED.json"
    report=read(p)
    b=read(checked(report["B_receipt"]))
    summary=report["B_summary"]
    need(report["scope"]==MONTH and report["status"]=="PASS" and report["formal_write"] is False
         and summary["full_keys"]==31598 and summary["sample_keys"]==1464 and
         summary["differences"]=={"structure":0,"sample":0} and b["task_identity"]==month["native_task_identity"],
         "MONTHLY_INDEPENDENT_B_COVERAGE")
    for k in ("native_compute","native_B"):
        e=read(checked(report[k]["receipt"]))
        need(e["native_exit"]==e["supervisor_exit"]==0 and e["reason"] is None,"MONTHLY_NATIVE_TERMINAL")
    return {"verified":pin(p),"receipt":report["B_receipt"],"coverage":summary}


def end_synthetic(role, root, prepared):
    task=prepared["tasks"][role]
    folder=root/role/"state/attempts"/task["id"]
    exits={}
    for phase in ("compute","check"):
        p=folder/f"{phase}-001/exit.json"
        result=read(p)
        need(result["native_exit"]==result["supervisor_exit"]==0,"SYNTHETIC_NATIVE_NONZERO")
        exits[phase]=pin(p)
    path=folder/"check-001/receipt.json"
    witness=read(path)
    need(witness["status"]=="passed" and witness["complete"] and witness["task_identity"]==task["identity"],
         "SYNTHETIC_B_RECEIPT_DRIFT")
    return {"phases":exits,"receipt":pin(path),"identity":task["identity"]}


def synthetic_data(fixture):
    p=Path(fixture)
    need(p.is_absolute() and p.resolve()==p and p.name=="FIXTURE.json" and
         (HERE.parents[1]/"synthetic") in p.parents and (p.parent/"SYNTHETIC_ONLY").read_text()=="WAVE17_SYNTHETIC\n",
         "SYNTHETIC_FIXTURE_PATH_REQUIRED")
    value=read(p)
    need(value["type"]=="WAVE17_SYNTHETIC" and value["case"] in {
         "success","month_failure","daily_failure","month_timeout","daily_timeout","prepare_failure","prepare_timeout"},
         "SYNTHETIC_FIXTURE_SCOPE")
    need(value["branch_seconds"].keys()=={"month","daily"} and all(
         0<float(v)<=20 for v in (value["prep_seconds"],*value["branch_seconds"].values())),"SYNTHETIC_TIME_BUDGET")
    lock=p.parent/"only-synthetic.lock"
    need(lock.resolve()==lock and lock!=REAL_LOCK,"SYNTHETIC_LOCK_ONLY")
    return p.parent,value,lock


def execute(mode, job, ctx, lock, identity, available, stop):
    result=None
    shared=None
    outcome={}
    drain_result=None
    active={}
    closure={"controller_fd_closed":False,"actual_acquisition":None}
    grace,drain_time=(2,4) if mode=="synthetic" else (45,30)
    try:
        shared=os.open(lock,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
        info=os.fstat(shared)
        need(stat.S_ISREG(info.st_mode) and info.st_nlink==1,"UNSAFE_SHARED_LEASE_PATH")
        fcntl.flock(shared,fcntl.LOCK_EX|fcntl.LOCK_NB)
        closure["actual_acquisition"]=seal(job/"LOCK_ACQUIRED.json",{"at":now(),"pid":os.getpid(),"fd":shared,
                                     "path":str(lock),"device":info.st_dev,"inode":info.st_ino,"mode":mode})
        if mode=="real":
            release,pair,month,slot_ref,slot,deadline=ctx
            real_config(release)
            real_formal()
            checked(slot_ref)
            live_predecessors(slot["predecessors"])
            day=checked(release["source"]["daily_prepare"])
            prepare=[str(PY),"-B","-u",str(day),"prepare","--slot",slot_ref["path"],"--slot-sha256",slot_ref["sha256"],
                     "--production-lease-fd",str(shared)]
            prep_limit=min(deadline,time.monotonic()+14600)
        else:
            root,fixture=ctx
            prepare=[str(PY),"-I","-B",str(HERE/"synthetic_child.py"),"prepare",str(root),str(shared)]
            prep_limit=time.monotonic()+fixture["prep_seconds"]

        need(not stop,"CONTROLLER_STOPPED_BEFORE_PREPARE")
        active={"daily_prepare":journal_launch(job,"daily_prepare",prepare,shared,identity,prep_limit)}
        result=wait_all(job,active,stop,grace)["daily_prepare"]
        outcome["daily_prepare"]=result
        need(result["native_exit"]==0 and result["interruption"] is None and "terminal_evidence_error" not in result,
             "DAILY_PREPARATION_FAILED_NO_PRODUCTION")
        if mode=="real":
            daily,prepared=final_day(result,pair,lock,shared,Path(day).parent/"FINAL_BOARD_PLAN.json")
            need(time.monotonic()<deadline and not stop,"PAIR_SLOT_ENDED_BEFORE_DISPATCH")
            real_config(release)
            real_formal()
            caps=read(checked(pair["host_resources"]))["monthly_and_daily_declared_simultaneous_compute_cap"]
            need(available()>=caps["group_rss_bytes"] and all(
                shutil.disk_usage(Path(x)).free>=caps["required_shared_reserve_bytes"]+caps["product_cap_bytes"]
                for x in (month["owner"],prepared["board"])),"PAIR_DISPATCH_RESOURCE_ADMISSION")
            meta=seal(job/"MONTHLY_DISPATCH_AUTHORITY.json",{
                "parent_pid":os.getpid(),"parent_identity":identity(os.getpid()),"fd":shared,"device":info.st_dev,
                "inode":info.st_ino,"exact_lock_path":str(lock),"acquisition":closure["actual_acquisition"],
                "release":pin(RELEASE),"slot":slot_ref,"month":pair["frozen_pair"]["monthly"]["binding"],
                "completed_daily_plan":pin(Path(day).parent/"FINAL_BOARD_PLAN.json"),
            })
            month_argv=[str(PY),"-I","-B",str(checked(release["source"]["month_worker"])),str(job),meta["sha256"]]
            limits={"month":min(deadline,time.monotonic()+7300),"daily":min(deadline,time.monotonic()+14500)}
        else:
            payload=read(checked(result["stdout"]))
            need(payload==read(root/"FINAL_SYNTHETIC_PLAN.json") and payload["synthesis"]=="WAVE17_SYNTHETIC"
                 and payload["shared_fd"]==shared and payload["producer_pid"]==result["pid"],"SYNTHETIC_PREP_CONTROL_DRIFT")
            prepared=payload
            month_argv=[str(PY),"-I","-B",str(HERE/"synthetic_child.py"),"month",str(root),str(shared)]
            daily=[str(PY),"-I","-B",str(HERE/"synthetic_child.py"),"daily",str(root),str(shared)]
            limits={role:time.monotonic()+fixture["branch_seconds"][role] for role in ("month","daily")}
        need(not stop,"CONTROLLER_STOPPED_BEFORE_PAIR")
        failures={}
        for label,argv in (("month",month_argv),("daily",daily)):
            try:
                active[label]=journal_launch(job,label,argv,shared,identity,limits[label])
            except (ValueError,OSError) as exc:
                failures[label]=str(exc)
        terminal=wait_all(job,active,stop,grace)
        outcome["lanes"]=terminal
        outcome["spawn_failures"]=failures
        outcome["successful_business_receipts"]={}
        for label,record in terminal.items():
            if record["native_exit"]!=0 or record["interruption"] or record.get("terminal_evidence_error"):
                continue
            try:
                if mode=="real":
                    ev=end_daily(pair,prepared) if label=="daily" else end_month(month)
                else:
                    ev=end_synthetic(label,root,prepared)
                outcome["successful_business_receipts"][label]=ev
            except (ValueError,OSError,KeyError) as exc:
                failures[label]=str(exc)
        status="PASS_PAIR" if set(outcome["successful_business_receipts"])=={"month","daily"} else "ISSUES_ONE_OR_BOTH_LANES_FAILED"
    except (ValueError,OSError,KeyError,TypeError,subprocess.SubprocessError) as exc:
        status="BLOCKED_BEFORE_PAIR" if not outcome.get("lanes") else "ISSUES"
        outcome["reason"]=str(exc)
    finally:
        if shared is not None:
            try:
                if active:
                    outcome["settled_after_controller_error"]=wait_all(job,active,True,grace)
                if closure["actual_acquisition"] is not None:
                    drain_result=drain(lock,identity,drain_time)
            except (Refused,OSError,subprocess.SubprocessError) as exc:
                drain_result={"all_other_openers_gone":False,"reason":str(exc)}
            finally:
                os.close(shared)
                closure["controller_fd_closed"]=True
                closure["controller_close_at"]=now()
    if drain_result is not None and not drain_result["all_other_openers_gone"]:
        status="ISSUES_DESCENDANT_DRAIN_UNCONFIRMED"
    return {"status":status,"at":now(),"process_waited":outcome,
            "lease":{"controller":closure,"preclose_drain":drain_result,"explicit_unlock_called":False},
            "production_mode":mode=="real","formal_ledger_written":False}


def audit_bundle(release, release_ref, identity):
    pair,month=real_config(release)
    formal=real_formal()
    prereq={name:pin(LANES/relative) for name,relative in (
        ("technology","technical/wave8/EXECUTION_RESULT.json"),("cross26","cross26/wave6/NATIVE_RESULT.json"))}
    live_predecessors(prereq)
    day=pair["frozen_pair"]["daily"]
    board=Path(day["board"])
    return {"status":"VERIFIED_CONTROLLER_INTERFACES_NO_SLOT_CLAIMED","at":now(),"release":release_ref,
            "audit_process_identity":identity(os.getpid()),"predecessors":prereq,"formal":formal,
            "monthly_scope":month["scope"],"monthly_identity":month["native_task_identity"],
            "daily_scope":day["scope"],"daily_owner":str(board),"daily_final_config_exists":(board/"config.json").is_file(),
            "real_lock_stat_or_opened":False,"production_launched":False}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("audit","real","synthetic"))
    parser.add_argument("--job")
    parser.add_argument("--release-sha256",required=True)
    parser.add_argument("--fixture",type=Path)
    parser.add_argument("--wait-seconds",type=int,default=480)
    args=parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,"USE_PYTHON_I_B")
    stop=[]
    for sig in SIGNALS:
        signal.signal(sig,lambda code,frame:stop.append(code))
    release,release_ref=load_release(args.release_sha256)
    need(args.mode != "real", "CANDIDATE_HAS_NO_PRODUCTION_SLOT")
    _supervisor,identity,available=runtime(release["installed"])
    if args.mode=="audit":
        need(args.job is args.fixture is None,"AUDIT_ACCEPTS_ONLY_RELEASE_PIN")
        print(json.dumps(audit_bundle(release,release_ref,identity),ensure_ascii=False))
        return 0
    need(args.job and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,60}",args.job),"JOB_LABEL")
    if args.mode=="synthetic":
        fixture_root,fixture,lock=synthetic_data(args.fixture)
        job=fixture_root/"journal"
        ctx=(fixture_root,fixture)
    else:
        need(args.fixture is None and 1<=args.wait_seconds<=900,"REAL_ARGUMENTS")
        directory=HERE/"controller_runs"
        directory.mkdir(exist_ok=True)
        need(directory.resolve()==directory and directory.is_dir(),"CONTROLLER_JOURNAL_PATH")
        job=directory/args.job
        lock=REAL_LOCK
    try:
        job.mkdir()
    except FileExistsError:
        print(json.dumps({"status":"DUPLICATE_RUN_REFUSED","journal":str(job)},ensure_ascii=False))
        return 73
    if args.mode=="real":
        try:
            ctx=authorize(job,release,release_ref,identity,args.wait_seconds,stop)
            ctx=(release,*ctx)
        except (Refused,OSError,KeyError,TypeError,ValueError) as exc:
            seal(job/"RESULT.json",{"status":"CONTROLLER_ADMISSION_REFUSED","reason":str(exc),"real_lock_opened":False})
            print(str(exc),file=sys.stderr)
            return 75
    final=execute(args.mode,job,ctx,lock,identity,available,stop)
    seal(job/"RESULT.json",final)
    print(json.dumps(final,ensure_ascii=False))
    return 0 if final["status"]=="PASS_PAIR" else 1


if __name__=="__main__":
    try:
        sys.exit(main())
    except (ValueError,OSError,KeyError,TypeError) as error:
        print(json.dumps({"status":"PAIR_REFUSED","reason":str(error)},ensure_ascii=False),file=sys.stderr)
        sys.exit(75)
