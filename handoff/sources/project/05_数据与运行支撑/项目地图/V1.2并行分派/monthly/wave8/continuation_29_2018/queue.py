"""Honor the observed earlier technical waiter, then use the isolate's real shared flock."""
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from zoneinfo import ZoneInfo

HERE=Path(__file__).resolve().parent
LANES=HERE.parents[2]
TECH=LANES/"technical/wave6/TRIALS.jsonl"
WAVE8=HERE.parent
TECH_PID=64229


def records():
    rows=[]
    for line in TECH.read_bytes().splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


def remember(event, **kwargs):
    print(json.dumps({"at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
                      "event":event,**kwargs},ensure_ascii=False),flush=True)


def main():
    wait_s=1800
    seen=[row for row in records() if row["event"]=="LOCK_WAIT" and row.get("pid")==TECH_PID]
    if len(seen)!=1:
        raise RuntimeError("Earlier technical queue record changed")
    remember("EARLIER_TECH_WAITER_OBSERVED",row=seen[0])
    end=time.monotonic()+wait_s
    while True:
        acquired=[row for row in records() if row["event"]=="LOCK_ACQUIRED" and row.get("pid")==TECH_PID]
        if acquired:
            remember("EARLIER_TECH_FLOCK_ACQUIRED",row=acquired[0])
            break
        actual=subprocess.run(["ps","-p",str(TECH_PID),"-o","stat=,command="],capture_output=True,text=True).stdout.strip()
        if not actual or actual.startswith("Z") or "technical/wave6/run_wave6.py" not in actual:
            remember("EARLIER_TECH_WAITER_EXITED",pid=TECH_PID)
            break
        if time.monotonic()>=end:
            remember("EARLIER_TECH_WAITER_STILL_QUEUED",pid=TECH_PID)
            return 75
        time.sleep(3)
    command=[sys.executable,"-B","-u",str(WAVE8/"next_recovery.py"),"run",str(wait_s)]
    remember("ENTER_MONTH61_NATIVE_LOCK_QUEUE",command=command)
    os.execv(command[0],command)


if __name__=="__main__":
    raise SystemExit(main())
