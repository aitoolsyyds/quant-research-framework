"""Review the exact parent process using a synthetic lock and the installed native chain."""
import fcntl
import json
from pathlib import Path
import subprocess
import time

from pair_parent import (HERE, MONTHLY, PY, RELEASE, DAY, final_day, load, need, pin, read, seal)

CASES=("success","month_failure","daily_failure","month_timeout","daily_timeout","prepare_failure","prepare_timeout")
IDS={"month":"synthetic-month-33-2012","daily":"synthetic-daily-51-2023"}


def values(path, payload):
    path.write_text(json.dumps(payload,ensure_ascii=False,indent=2)+"\n")


def fixture(root,case,digest,kit,old):
    root.mkdir()
    kit.configure(root,"inherited-pair",old)
    source=root/"synthetic-production.lock"
    lock=root/"only-synthetic.lock"
    source.rename(lock)
    (root/"SYNTHETIC_ONLY").write_text("WAVE17_SYNTHETIC\n")
    branch={"month":15,"daily":15}
    if case.endswith("_timeout") and not case.startswith("prepare"):
        branch[case.split("_")[0]]=1.7
    seal(root/"FIXTURE.json",{"type":"WAVE17_SYNTHETIC","case":case,"release_sha256":digest,
                             "prep_seconds":.75 if case=="prepare_timeout" else 15,"branch_seconds":branch})
    for role in IDS:
        place=root/role
        data=read(place/"input.json")
        data["fds"]["production"]=str(lock)
        values(place/"input.json",data)
        cp=place/"config.json"
        c=read(cp)
        row,=c["tasks"]
        row["inputs"]=[pin(place/"input.json")]
        row.update(max_attempts=1,resume_policy="fresh_only" if role=="daily" else "checkpoint")
        values(cp,c)
        adapter=place/"synthetic_adapter.py"
        code=adapter.read_text()
        start='        exclusive_json(output/"computed_at.json",{"finished_ns":time.monotonic_ns()})'
        need(code.count(start)==1,"SYNTHETIC_WORKER_PROJECTION_CHANGED")
        if case==f"{role}_failure":
            extra='        exclusive_json(output/"PART.json",{"partial":true})\n        return 13\n'.replace(":true",":True")
        elif case==f"{role}_timeout":
            extra='        time.sleep(10)\n'
        elif case.endswith("_timeout") and not case.startswith("prepare"):
            extra='        time.sleep(2.7)\n'
        else:
            extra='        time.sleep(.25)\n'
        adapter.write_text(code.replace(start,extra+start))
        policy=place/"policy.json"
        p=read(policy)
        for reg in p["entries"]:
            for i,ref in enumerate(reg["pins"]):
                if Path(ref["path"])==adapter:
                    reg["pins"][i]=pin(adapter)
        values(policy,p)
    return lock


def invocation(root,digest):
    return [str(PY),"-I","-B",str(HERE/"pair_parent.py"),"synthetic","--job",root.name,
            "--release-sha256",digest,"--fixture",str(root/"FIXTURE.json")]


def guarded_probe(lock,wants_block):
    with lock.open("rb") as candidate:
        try:
            fcntl.flock(candidate,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            need(wants_block,"OUTSIDE_LOCK_STILL_OCCUPIED")
            return "DENIED"
        need(not wants_block,"OUTSIDE_LOCK_ENTERED_CONCURRENT_GROUP")
        return "ACQUIRED"


def check_held(root,process,lock):
    limit=time.monotonic()+6
    markers={role:root/role/"outputs"/task/"observed_compute.json" for role,task in IDS.items()}
    while not all(p.exists() for p in markers.values()):
        need(process.poll() is None and time.monotonic()<limit,"CONCURRENT_REAL_ADAPTER_MARKERS_NOT_FOUND")
        time.sleep(.02)
    wait={role:read(p) for role,p in markers.items()}
    need(all(set(r["descriptors"])=={"production","private"} for r in wait.values())
         and wait["month"]["descriptors"]["production"]==wait["daily"]["descriptors"]["production"],
         "SHARED_AND_PRIVATE_FDS_NOT_PROPAGATED")
    for role,row in wait.items():
        p=root/role/"state/scheduler.lock"
        need(guarded_probe(p,True)=="DENIED" and row["pid"]>0,"PRIVATE_LOCK_UNHELD")
    need(guarded_probe(lock,True)=="DENIED","THIRD_PARTY_TOOK_LOCK")
    return wait


def run_case(root,case,digest,lock):
    argv=invocation(root,digest)
    out,err=root/"test_parent.stdout",root/"test_parent.stderr"
    duplicate=None
    active=None
    with out.open("xb") as o,err.open("xb") as e:
        parent=subprocess.Popen(argv,stdout=o,stderr=e,stdin=subprocess.DEVNULL)
        try:
            if not case.startswith("prepare"):
                active=check_held(root,parent,lock)
                if case=="success":
                    contender=subprocess.run(argv,capture_output=True,text=True,timeout=10)
                    need(contender.returncode==73 and json.loads(contender.stdout)["status"]=="DUPLICATE_RUN_REFUSED",
                         "LIVE_REPEAT_STARTED")
                    duplicate={"exit":contender.returncode,"stdout":contender.stdout.strip()}
                for role in IDS:
                    (root/role/"FIXTURE_RELEASE").touch()
            code=parent.wait(timeout=20)
        finally:
            if parent.poll() is None:
                parent.terminate()
                try:
                    parent.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    parent.kill()
                    parent.wait(timeout=6)
    status=read(root/"journal/RESULT.json")
    need(guarded_probe(lock,False)=="ACQUIRED" and status["lease"]["controller"]["controller_fd_closed"]
         and status["lease"]["preclose_drain"]["all_other_openers_gone"], "FINAL_FAKE_LEASE_NOT_RELEASED")
    waits=status["process_waited"]
    prep=waits["daily_prepare"]
    if case.startswith("prepare"):
        need(code==1 and not (root/"journal/month.launch.json").exists() and not (root/"journal/daily.launch.json").exists()
             and status["status"]=="BLOCKED_BEFORE_PAIR","PREP_FAILURE_OR_TIMEOUT_DISPATCHED_LANES")
        if case=="prepare_timeout":
            need(prep["interruption"]=="LANE_TIMEOUT" and prep["native_exit"]!=0,"PREPARATION_TIMEOUT_NOT_SIGNALED")
        else:
            need(prep["native_exit"]==19,"PREPARATION_NATIVE_EXIT_CHANGED")
    else:
        need(prep["native_exit"]==0 and active is not None and
             all(read(root/f"journal/{role}.launch.json")["at"]>=prep["at"] for role in IDS),
             "PREPARATION_DID_NOT_SETTLE_BEFORE_FANOUT")
        waits2=waits["lanes"]
        need(waits2.keys()==IDS.keys() and all(r["source"]=="OWN_SUBPROCESS_WAIT" for r in waits2.values()),
             "MISSING_REAL_TERMINAL_PROOF")
        if case=="success":
            need(code==0 and set(waits["successful_business_receipts"])==set(IDS),"DUAL_NATIVE_SUCCESS_NOT_RECORDED")
            pins=[row["receipt"] for row in waits["successful_business_receipts"].values()]
            check_time=pin(root/"journal/RESULT.json")
            again=subprocess.run(argv,capture_output=True,text=True,timeout=10)
            need(again.returncode==73 and pin(root/"journal/RESULT.json")==check_time
                 and all(pin(row["path"])==row for row in pins),"TERMINAL_DUPLICATE_CHANGED_ACCEPTED_RESULTS")
            duplicate["terminal_repeat_exit"]=again.returncode
        else:
            failed=case.split("_")[0]
            other="daily" if failed=="month" else "month"
            need(code==1 and status["status"]=="ISSUES_ONE_OR_BOTH_LANES_FAILED"
                 and set(waits["successful_business_receipts"])=={other} and waits2[other]["native_exit"]==0
                 and waits2[failed]["native_exit"]!=0 and waits2[other]["at"]>=waits2[failed]["at"],
                 "FAILED_OR_TIMED_OUT_BRANCH_PREEMPTED_SUCCESSFUL_SIBLING")
            if case.endswith("_timeout"):
                need(waits2[failed]["interruption"]=="LANE_TIMEOUT"
                     and waits2[other]["interruption"] is None,"PER_LANE_TIMEOUT_NOT_ISOLATED")
    return {"argv":argv,"exit":code,"result":pin(root/"journal/RESULT.json"),"parent_stdout":pin(out),
            "parent_stderr":pin(err),"adapters_observed_together":active,"duplicate_proof":duplicate}


def contract_check(suite):
    # Feed the production result decoder a sandbox copy of the daily producer's wire format.
    root=suite/"daily_contract"
    root.mkdir()
    board=root/"board"
    board.mkdir()
    scheduler=Path(read(RELEASE)["installed"]["scheduler"]["path"])
    real_policy=board/"policy.json"
    config=board/"config.json"
    values(real_policy,{"fixture":True})
    values(config,{"fixture":True})
    final=board/"FINAL.json"
    stage={}
    for phase in ("projection","expected","producer_preflight","production_plan","installed"):
        launch=seal(root/f"{phase}.launch.json",{"pid":42})
        log=root/f"{phase}.log"
        values(log,({"dry_run":True,"tasks":[{"id":DAY,"resume_policy":"fresh_only","identity":"fixture_identity"}],
                      "versions":{"config_sha256":pin(config)["sha256"],"policy_sha256":pin(real_policy)["sha256"]}}
                    if phase=="installed" else {"sample":True}))
        exit=seal(root/f"{phase}.exit.json",{"pid":42,"native_exit":0,"native_wait":True,"reason":None,
                                          "launch":launch,"log":pin(log)})
        stage[phase]=(launch,exit,pin(log))
    bound={"task":DAY,"identity":"fixture_identity","config":pin(config),"policy":pin(real_policy),
           "native_plan":stage["installed"][2],"native_exit":stage["installed"][1],"board":str(board),
           "native_preparation":{r:list(v[:2]) for r,v in stage.items() if r!="installed"},
           "runs_production":False,"scheduler":pin(scheduler)}
    values(final,bound)
    lock=root/"only-synthetic.lock"
    actual=[str(PY),"-B","-u",str(scheduler),"--config",str(config),"--policy",str(real_policy),"run",
            "--production-lease-fd","8","--production-lease-path",str(lock)]
    response=root/"stdout.json"
    values(response,bound|{"inherited_scheduler_argv":actual})
    pair={"frozen_pair":{"daily":{"board":str(board),"policy":pin(real_policy)}},"installed_version":{"scheduler":pin(scheduler)}}
    got,_=final_day({"stdout":pin(response)},pair,lock,8,final)
    need(got==actual,"FINAL_DAILY_WIRE_FORM")
    values(response,bound|{"inherited_scheduler_argv":actual[:-3]+["22",*actual[-2:]]})
    try:
        final_day({"stdout":pin(response)},pair,lock,8,final)
    except ValueError as e:
        need(str(e)=="UNEXPECTED_DAILY_INHERITED_RUN_COMMAND","WRONG_FD_REJECTION")
        return {"exact_native_plan_shape_passed":True,"changed_fd_rejected":True,"real_entry_invoked":False}
    raise AssertionError("BAD_FD_ALLOWED")


def main():
    digest=pin(RELEASE)["sha256"]
    base=HERE/"synthetic"
    base.mkdir(exist_ok=True)
    suite=base/"acceptance-final"
    suite.mkdir()
    kit=load("_wave13_test_fixture",MONTHLY/"wave13/acceptance.py")
    old=read(MONTHLY/"wave13/RELEASE.json")
    locks={case:fixture(suite/case,case,digest,kit,old) for case in CASES}
    # Keep one two-lane sandbox at a time, independently of real production reservations.
    results={}
    for case in CASES:
        results[case]=run_case(suite/case,case,digest,locks[case])
        print(case,results[case]["exit"],flush=True)
    blocked=suite/"external_busy"
    busy=fixture(blocked,"success",digest,kit,old)
    with busy.open("rb") as owner:
        fcntl.flock(owner,fcntl.LOCK_EX)
        probe=subprocess.run(invocation(blocked,digest),capture_output=True,text=True,timeout=10)
        need(probe.returncode==1 and not (blocked/"journal/LOCK_ACQUIRED.json").exists()
             and not (blocked/"journal/daily_prepare.launch.json").exists(),"OTHER_OWNER_BUSY_NOT_REFUSED")
        until=read(blocked/"journal/RESULT.json")
        need(until["status"]=="BLOCKED_BEFORE_PAIR","BUSY_STATUS_CHANGED")
    results["external_busy"]={"exit":probe.returncode,"result":pin(blocked/"journal/RESULT.json")}
    print(json.dumps(seal(HERE/"SYNTHETIC_ACCEPTANCE_FINAL.json",{"status":"PASS","cases":results,
          "daily_result_protocol":contract_check(suite),"installed_native_compute_and_check_exercised":True,
          "real_slot_used":False,"real_shared_lock_touched":False,"real_data_opened":False}),ensure_ascii=False))


if __name__=="__main__":
    main()
