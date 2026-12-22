"""Launch the controller-authorized single original MONTH61 path, once."""
import importlib.util
import json
from pathlib import Path
import signal
import subprocess
import sys
import time

from preview import (HERE, MONTHLY, LANES, ROOT, LOCK, M33, PY, checked, now, pin, read, require, seal,
                     snapshot_formal)

OWNER=MONTHLY/"wave10"
RECOVER=OWNER/"recovery.py"
RUN=OWNER/M33
PREFIX=HERE/"live_month33"
ARGV=[str(PY),"-B",str(RECOVER),"run","0"]


def passive():
    lease=LOCK.stat()
    opened=subprocess.run(["lsof","-nP","-t","--",str(LOCK)],capture_output=True,text=True,timeout=8)
    require(opened.returncode in (0,1) and not opened.stderr,"LIVECHECK_LSOF_FAILED")
    process=subprocess.run(["ps","-ww","-axo","pid=,ppid=,pgid=,stat=,lstart=,command="],
                           capture_output=True,text=True,check=True,timeout=8)
    runner_paths=("monthly/wave10/","daily6/wave7/","technical/wave8/","cross26/wave6/",
                  "fiscal/wave11/","daily6/wave6/","cross26/wave5/")
    found=[]
    for line in process.stdout.splitlines():
        pid,ppid,pgid,state,day,month,date,clock,year,command=line.strip().split(maxsplit=9)
        python=Path(command.split()[0]).name.lower().startswith("python")
        if python and not state.startswith(("T","Z")) and any(token in command for token in runner_paths):
            found.append({"pid":int(pid),"state":state,"command":command})
    return {"at":now(),"lock_path":str(LOCK),"device":lease.st_dev,"inode":lease.st_ino,
            "openers":[int(x) for x in opened.stdout.splitlines() if x.isdecimal()],
            "published_processes":found,"lsof_exit":opened.returncode,"acquired_here":False}


def start_identity(pid):
    ps=subprocess.run(["ps","-ww","-p",str(pid),"-o","pid=,ppid=,pgid=,stat=,lstart=,command="],
                      capture_output=True,text=True,timeout=6)
    if not ps.stdout.strip():
        return None
    current=ps.stdout.strip()
    fields=current.split(maxsplit=9)
    return {"pid":pid,"pgid":int(fields[2]),"start_time":" ".join(fields[4:9]),"evidence":current}


def source_ownership():
    spec=importlib.util.spec_from_file_location("_wave10_read_only_owner",RECOVER)
    native=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(native)
    return native.target_ownership(M33)


def prefixes(path):
    return [json.loads(x) for x in path.read_bytes().splitlines() if x.startswith(b"{")]


def main():
    PREFIX.mkdir()
    prepared=read(OWNER/"RESULT.json")
    require(checked(prepared["recovery"])==RECOVER and checked(prepared["exact_isolated_node"]).parent==RUN,
            "MONTH33_ORIGINAL_PINS_CHANGED")
    scan=snapshot_formal()
    require(not scan["monthly33_current_append_events"] and scan["daily51_finalized_formally"],
            "FORMAL_MONTH33_OR_DAILY51_ADMISSION_CHANGED")
    owner_evidence=source_ownership()
    require(not (RUN/"native_state").exists() and not (RUN/"runs"/M33).exists(),"MONTH33_EXISTING_NATIVE_PATH")
    log=OWNER/"ACTIVITY.jsonl"
    history_len=len(prefixes(log))
    observation=passive()
    pre={"scope":M33,"at":now(),"argv":ARGV,"existing_historical_owner":owner_evidence,"formal_snapshot":scan,
         "original_recovery":prepared["recovery"],"original_node":prepared["exact_isolated_node"],
         "shared":observation,"central_order":["month61.33.2012","tech265.03.2010.SHARADAR:192451","cross26.00.2016.segment.032_040"]}
    seal(PREFIX/"PRELAUNCH.json",pre)
    if observation["openers"] or observation["published_processes"]:
        print(json.dumps({"status":"FRESH_LOCK_OR_OWNER_CONFLICT","receipt":pin(PREFIX/"PRELAUNCH.json")},ensure_ascii=False))
        return 75
    started=now()
    begin=time.monotonic()
    common=PREFIX/"native.stdout"
    error=PREFIX/"native.stderr"
    with common.open("xb") as out, error.open("xb") as err:
        native=subprocess.Popen(ARGV,cwd=ROOT,stdin=subprocess.DEVNULL,stdout=out,stderr=err,start_new_session=True)
        ident=start_identity(native.pid)
        seal(PREFIX/"LAUNCH.json",{"at":started,"pid":native.pid,"supervisor_pid":__import__("os").getpid(),
                                   "process_start":ident,"argv":ARGV,"cwd":str(ROOT)})
        print(json.dumps({"scope":M33,"pid":native.pid,"process_start":ident,"launch":pin(PREFIX/"LAUNCH.json")},ensure_ascii=False),flush=True)
        real_lock=None
        while native.poll() is None:
            if real_lock is None:
                for row in prefixes(log)[history_len:]:
                    if row.get("event")=="SHARED_HEAVY_LOCK_ACQUIRED" and row.get("pid")==native.pid:
                        shared=passive()
                        require((row["device"],row["inode"])==(observation["device"],observation["inode"]),
                                "ORIGINAL_RECORDED_A_DIFFERENT_LOCK")
                        real_lock={"acquired_event":row,"concurrent_descriptor_readback":shared}
                        seal(PREFIX/"REAL_ACQUIRE.json",real_lock)
                        print(json.dumps(real_lock,ensure_ascii=False),flush=True)
            time.sleep(.2 if real_lock is None else 2)
        code=native.wait()
    current=passive()
    terminal={"status":"NATIVE_WAIT_COMPLETE" if code==0 else "NATIVE_WAIT_NONZERO","at":now(),"scope":M33,
              "argv":ARGV,"pid":native.pid,"process_start":ident,"native_exit":code,"own_subprocess_wait":True,
              "wall_seconds":time.monotonic()-begin,"real_acquisition":real_lock,"after_exit":current,
              "stdout":pin(common),"stderr":pin(error)}
    seal(PREFIX/"NATIVE_TERMINAL.json",terminal)
    print(json.dumps(terminal,ensure_ascii=False),flush=True)
    return 0 if code==0 else (128-code if code<0 else code)


if __name__=="__main__":
    sys.exit(main())
