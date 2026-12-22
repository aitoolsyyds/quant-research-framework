"""Read-only macOS observer for nominated native process groups. Emits JSONL on stdout."""
import argparse
from datetime import datetime, timezone
import json
import subprocess
import time


def cpu_seconds(field):
    days, sep, elapsed = field.partition("-")
    if not sep:
        days, elapsed = "0", days
    seconds = 0.0
    for value in elapsed.split(":"):
        seconds = seconds * 60 + float(value)
    return int(days) * 86400 + seconds


def snapshot(groups):
    data = subprocess.check_output(
        ["/bin/ps","-axo","pid=,ppid=,pgid=,rss=,time=,state=,lstart="], text=True
    )
    members = []
    for raw in data.splitlines():
        pid, ppid, pgid, rss, cpu, state, start = raw.split(maxsplit=6)
        if int(pgid) in groups and not state.startswith("Z"):
            members.append({"pid":int(pid),"ppid":int(ppid),"pgid":int(pgid),"started":start,
                            "rss_bytes":1024*int(rss),"process_cpu_seconds":cpu_seconds(cpu)})
    return members


def observe(groups, interval, samples):
    started = time.monotonic()
    leaders = {}
    cpu_highwater = {}
    print(json.dumps({"type":"observer_started","pgids":sorted(groups),"sample_seconds":interval,
                      "sample_count_at_most":samples,"cpu_is_sampled_lower_bound":True,"writes_or_signals":False}),flush=True)
    for count in range(samples):
        rows = snapshot(groups)
        for g in groups:
            current = next((p for p in rows if p["pid"]==g),None)
            if current:
                identity=current["started"]
                if g in leaders and leaders[g]!=identity:
                    raise RuntimeError(f"Process group identifier reused: {g}")
                leaders[g]=identity
        measured = []
        for g in sorted(groups):
            rows_g=[p for p in rows if p["pgid"]==g]
            for p in rows_g:
                key=(g,p["pid"],p["started"])
                cpu_highwater[key]=max(cpu_highwater.get(key,0),p["process_cpu_seconds"])
            measured.append({"pgid":g,"leader_started":leaders.get(g),"live_members":len(rows_g),
                             "rss_sample_bytes":sum(p["rss_bytes"] for p in rows_g),
                             "observed_sum_cpu_lower_bound_seconds":sum(v for k,v in cpu_highwater.items() if k[0]==g),
                             "members":rows_g})
        print(json.dumps({"type":"sample","at":datetime.now(timezone.utc).isoformat(),
                          "wall_since_observer_start_seconds":time.monotonic()-started,
                          "groups":measured}),flush=True)
        if not rows or count+1==samples:
            break
        time.sleep(interval)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pgid",type=int,action="append",required=True)
    parser.add_argument("--interval",type=float,default=3)
    parser.add_argument("--samples",type=int,default=40)
    a=parser.parse_args()
    if any(g<=0 for g in a.pgid) or not (1<=a.interval<=60 and 1<=a.samples<=1200):
        parser.error("Use positive PGIDs, 1–60 second intervals, and 1–1200 samples")
    observe(set(a.pgid),a.interval,a.samples)
