"""Read the shared flock's inherited descriptor once the authorized 29/2018 native worker is live."""
import json
from pathlib import Path
import subprocess
import sys
import time

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
import next_recovery as next_job


def process(pid, scope):
    text=subprocess.run(["ps","-p",str(pid),"-ww","-o","pid,ppid,pgid,stat,command"],
                        capture_output=True,text=True).stdout.splitlines()[1:]
    return [line.strip() for line in text if scope in line]


def observe():
    job=next_job.adapter()
    held=job["LOCK"]
    native=job["ATTEMPTS"]/"compute-001"
    activity=HERE.parent/"ACTIVITY.jsonl"
    deadline=time.monotonic()+3600
    while time.monotonic()<deadline:
        if (HERE/"run.exit").exists():
            return 75
        if (native/"adapter_launched.json").exists():
            launch=job["doc"](native/"adapter_launched.json")
            owner_records=[json.loads(line) for line in activity.read_bytes().splitlines()]
            accepted=[r for r in owner_records if r["event"]=="SHARED_HEAVY_LOCK_ACQUIRED" and r["scope"]==job["SCOPE"]]
            pids=[str(accepted[-1]["pid"]),str(launch["pid"]),str(launch["adapter_pid"])]
            descriptors=subprocess.run(["lsof","-Fnpc",str(held)],capture_output=True,text=True).stdout
            live=[line for pid in pids[1:] for line in process(pid,job["SCOPE"])]
            commits=job["verify_retained"](job["doc"](job["READSET"]))
            if len(live)==2 and all("p"+pid+"\n" in descriptors for pid in pids) and commits:
                p=HERE/"OWNED_FLOCK_AND_CHECKPOINT.json"
                matches=job["doc"](job["READSET"])["expected_parts"]
                job["save"](p,{"observed_at":job["now"](),"scope":job["SCOPE"],"holder":accepted[-1],
                               "native_adapter":job["pin"](native/"adapter_launched.json"),
                               "own_pids":pids,"native_live":live,"descriptors":descriptors,
                               "commits":commits,"checkpoint_keys":sum(matches[k]["keys"] for k in commits)})
                print(json.dumps(job["pin"](p),ensure_ascii=False))
                return 0
        time.sleep(4)
    return 75


if __name__=="__main__":
    raise SystemExit(observe())
