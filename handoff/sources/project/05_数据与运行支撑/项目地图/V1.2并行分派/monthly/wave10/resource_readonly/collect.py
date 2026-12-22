"""Collect already-recorded phase metrics and passive host observations without taking a lock."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from zoneinfo import ZoneInfo

HERE=Path(__file__).resolve().parent
MONTHLY=HERE.parents[1]
LANES=MONTHLY.parent
sys.path.insert(0,str(MONTHLY/"wave5"))
from check_batch import HIST, PIPE, ROOT, checked, doc, need, pin, save

DAILY_LANE=LANES/"daily6/wave3"
DAILY=HIST.parent/"V1.2全量验收/daily6_wave3_50_2023_run_002"
FISCAL_LANE=LANES/"fiscal/wave10"
FISCAL=FISCAL_LANE/"run-001"
TRANSCRIPT=Path("/Users/LOCAL_USER/.codex/sessions/2026/12/08/rollout-2026-12-08T00-38-29-REF_REDACTED.jsonl")
TZ=ZoneInfo("Australia/Melbourne")


def console(cmd):
    return subprocess.run(cmd,capture_output=True,text=True,check=True).stdout.strip()


def to_seconds(s):
    mins,secs=s.split(":",1)
    return int(mins)*60+float(secs)


def known_cpu_observations():
    """Extract exact earlier ps output lines for this chat, with the record hashes."""
    cases={
        57602:("month61.34.2024","compute","1:35.66"),
        62590:("fiscal162.201706.201707","compute","7:17.54"),
        70752:("fiscal162.201710.201711","compute","26:50.79"),
    }
    relevant=set(cases)|{77309,78243,73669,74336,75361,64365,69510}
    found={}
    for index,line in enumerate(TRANSCRIPT.open("rb"),1):
        if not any(str(pid).encode() in line for pid in relevant):
            continue
        item=json.loads(line)
        payload=item.get("payload",{})
        if payload.get("type") not in ("function_call_output","custom_tool_call_output"):
            continue
        for text in str(payload.get("output","")).replace("\\n","\n").splitlines():
            m=re.fullmatch(r"\s*(\d+)\s+(\d+)\s+(\d+:\d+)\s+(\d+:\d+\.\d+)\s+(\S+)\s*",text)
            if not m:
                continue
            pid=int(m[1])
            if pid in cases and m[4]==cases[pid][2]:
                scope,phase,_=cases[pid]
                found[pid]={"scope":scope,"phase":phase,"adapter_pid":pid,"ppid":int(m[2]),
                    "process_elapsed_ps":m[3],"cpu_time_while_alive_seconds":to_seconds(m[4]),
                    "cpu_kind":"observed cumulative process CPU at sampling instant, a lower bound on final CPU",
                    "observation_at":datetime.fromisoformat(item["timestamp"]).astimezone(TZ).isoformat(),
                    "ps_line":text.strip(),"transcript_file":str(TRANSCRIPT),"transcript_line":index,
                    "transcript_record_sha256":sha256(line).hexdigest()}
    need(set(found)==set(cases),"Archived known CPU snapshots not found")
    return found


def output_inventory(path):
    files=[p for p in path.rglob("*") if p.is_file()]
    return {"path":str(path),"apfs_device":path.stat().st_dev,"current_file_count":len(files),
            "current_logical_bytes":sum(p.stat().st_size for p in files)}


def phase(metric,output,kind,seconds,cpu,threads,cap):
    return {"native_exit":metric.get("native_exit",metric.get("exit_code")),
            "wall_seconds":seconds,"wall_measurement":kind,
            "actual_total_cpu_seconds":None,"observed_cpu_lower_bound":cpu,
            "configured_threads_per_pool":threads,"rss_budget_bytes":cap,
            "evidence":pin(output)}


def monthly(base,scope,cpu):
    node_path=base/f"{scope}.native_plan.json"
    node=doc(node_path)
    out=Path(node["task"]["outputs"][0])
    attempts=base/"native_state/attempts"/scope
    v=doc(base/"VERIFIED.json")
    scopes=[]
    for name,resource in (("compute",node["work_resource"]),("check",node["check_resource"])):
        folder=attempts/f"{name}-001"
        f=folder/"exit.json"
        e=doc(f)
        for ref in e["proofs"].values():
            checked(ref)
        need(e["native_exit"]==e["supervisor_exit"]==0,"Monthly native not complete")
        obs=cpu.get(e["adapter_pid"])
        if obs:
            need(obs["scope"]==scope and obs["phase"]==name and obs["ppid"]==e["supervisor_pid"],"CPU snapshot identity differs")
        item=phase(e,f,"native supervisor monotonic wall",e["wall_seconds"],obs,resource["threads"],resource["rss_bytes"])
        item.update(phase=name,pid=e["adapter_pid"],supervisor_pid=e["supervisor_pid"],
                    memory_bytes=e["peak_group_rss_sampled"],memory_kind="sampled resident bytes summed across worker process group",
                    writes=[str(folder)]+([str(out)] if name=="compute" else []))
        scopes.append(item)
    need(v["B_summary"]["differences"]=={"sample":0,"structure":0},"Monthly independent comparison failed")
    products=doc(checked(v["ready"]))
    return {"family":"MONTH61","scope":scope,"phases":scopes,"output":output_inventory(out),
            "structure_keys":v["B_summary"]["full_keys"],"independent_fixed_samples":v["B_summary"]["sample_keys"],
            "production_input_approved_cache_encoded_bytes_read":products["input_io"]["owned_cache_encoded_bytes"],
            "sqlite_write":False,"isolated_state":str(base/"native_state"),"node":pin(node_path),
            "produced_receipt":v["ready"],"independent_receipt":v["B_receipt"]}


def daily():
    config=DAILY/"config.json"
    c=doc(config)
    q=c["tasks"][0]
    scope=q["id"]
    native=DAILY/"native"
    launch=doc(native/"scheduler.launch.json")
    scheduler=doc(native/"scheduler.exit.json")
    v=doc(DAILY_LANE/"FINAL_READBACK.json")
    need(scheduler["native_exit"]==0 and v["status"]=="PASS"
         and v["independent_samples"]["differences"]==0 and launch["pid"]==scheduler["pid"],
         "Daily native or fixed sample validation failed")
    out=Path(q["outputs"][0])
    ready=out/"RESULT_READY.json"
    rows=[]
    for name,key in (("compute","daily6"),("check","comparison")):
        folder=DAILY/"state/attempts"/scope/f"{name}-001"
        fp=checked(v["native_exits"][name]["proof"])
        e=doc(fp)
        need(e["native_exit"]==e["supervisor_exit"]==0,"Daily stage did not settle")
        cap=c["resource_limits"]["classes"][key]
        start=folder/"adapter_launched.json"
        stop=folder/"worker_completed.json"
        seconds=(stop.stat().st_mtime_ns-start.stat().st_mtime_ns)/1e9
        item=phase(e,fp,"approximate, adapter-launch to worker-completion publication mtime; scheduler does not persist phase wall",
                   seconds,None,cap["threads"],cap["rss_bytes"])
        item.update(phase=name,pid=e["adapter_pid"],memory_bytes=e["peak_group_rss_sampled"],
                    memory_kind="sampled resident bytes summed across worker process group",
                    date_control_endpoints=[pin(start),pin(stop)],writes=[str(folder)]+([str(out)] if name=="compute" else []))
        rows.append(item)
    return {"family":"OTHER39-DAILY6","scope":scope,"phases":rows,"output":output_inventory(out),
            "structure_keys":v["keys"],"independent_fixed_samples":v["independent_samples"]["checked"],
            "true_scheduler_launch_to_wait_seconds":
                (datetime.fromisoformat(scheduler["at"])-datetime.fromisoformat(launch["at"])).total_seconds(),
            "scheduler_launch":pin(native/"scheduler.launch.json"),"scheduler_exit":pin(native/"scheduler.exit.json"),
            "sqlite_write":True,"isolated_state":str(DAILY/"state"),"sqlite":str(DAILY/"state/pipeline.sqlite3"),
            "config":pin(config),"produced_receipt":pin(ready)}


def fiscal(cpu):
    staged=doc(FISCAL_LANE/"STAGING.json")
    v=doc(FISCAL_LANE/"VERIFICATION.json")
    comp=doc(FISCAL/"independent_comparison.json")
    rows=[]
    for name,measured_rss,rss_cap in (("compute",v["compute_rss_bytes"],staged["caps"]["rss_bytes"]),
                                     ("check",v["check_peak_rss_bytes"],2*2**30)):
        starts=FISCAL/f"{name}.launch.json"
        wait=FISCAL/f"{name}.exit.json"
        a,e=doc(starts),doc(wait)
        need(a["pid"]==e["pid"] and checked(e["launched"])==starts and e["exit_code"]==0,"Fiscal failed native")
        secs=(datetime.fromisoformat(e["at"])-datetime.fromisoformat(a["at"])).total_seconds()
        obs=cpu.get(e["pid"])
        if obs:
            need(obs["scope"]==v["task_id"] and obs["ppid"]==v["native"][name]["ppid"],"Fiscal CPU identity differs")
        item=phase(e,wait,"native launch and real subprocess wait timestamps",secs,obs,staged["caps"]["threads"],rss_cap)
        item.update(phase=name,pid=e["pid"],memory_bytes=measured_rss,
                    memory_kind="adapter process exact OS high-water RSS (getrusage RUSAGE_SELF)",
                    date_control_endpoints=[pin(starts),pin(wait)],
                    writes=[str(starts),str(wait),str(FISCAL/f"{name}.identity.json"),str(FISCAL/f"{name}.log")]
                    +[str(FISCAL/("output" if name=="compute" else "independent_comparison.json"))])
        rows.append(item)
    need(v["prespecified_differences"]==0 and v["check_peak_rss_bytes"]==comp["peak_rss_bytes"],
         "Fiscal independent evidence failed")
    data=[a for a in map(json.loads,(FISCAL/"output/ledger.jsonl").read_bytes().splitlines()) if a["event"]=="PREPARED_RETURNED"]
    need(len(data)==len({r["path"] for r in data})==v["observed_approved_io"]["compute_prepared"]
         and sum(r["bytes"] for r in data)==v["observed_approved_io"]["compute_prepared_bytes"],
         "Fiscal prepared IO count differs")
    return {"family":"FISCAL162","scope":v["task_id"],"phases":rows,"output":output_inventory(FISCAL/"output"),
            "structure_keys":v["keys"],"independent_fixed_samples":v["prespecified_samples"],
            "sqlite_write":False,"native_controls":str(FISCAL),
            "prepared_bytes_read":v["observed_approved_io"]["compute_prepared_bytes"],
            "prepared_exact_objects":len(data),"verification":pin(FISCAL_LANE/"VERIFICATION.json"),
            "source_ledger":pin(FISCAL/"output/ledger.jsonl")},data


def host_snapshot():
    vm={}
    for line in console(["vm_stat"]).splitlines()[1:]:
        key,value=line.split(":",1)
        if key in {"Swapins","Swapouts","Pages occupied by compressor","Pages free"}:
            vm[key]=int(value.strip().rstrip("."))
    return {"at":datetime.now(TZ).isoformat(),"vm_pages":vm,"memory_pressure_text":console(["memory_pressure","-Q"]),
            "swap":console(["sysctl","-n","vm.swapusage"]),"load":console(["uptime"])}


def main():
    cpu=known_cpu_observations()
    fiscal_report,fiscal_inputs=fiscal(cpu)
    m46=monthly(MONTHLY/"wave7/month61.34.2024","month61.34.2024",cpu)
    m43=monthly(MONTHLY/"wave9/month61.43.2013","month61.43.2013",cpu)
    m29=monthly(MONTHLY/"wave8/month61.29.2018","month61.29.2018",cpu)
    day=daily()
    future=MONTHLY/"wave10/month61.33.2012/YEAR_READSET.json"
    tags=doc(future)
    board=doc(DAILY_LANE/"BOARD_REGISTRATION.json")
    files={"monthly_33_2012":{r["path"] for r in tags["prepared_payloads"]},
           "daily_50_2023":{r["path"] for r in board["prepared_parts"]},
           "fiscal_201710_201711":{r["path"] for r in fiscal_inputs}}
    common={f"{a}|{b}":sorted(files[a]&files[b]) for a,b in
            (("monthly_33_2012","daily_50_2023"),("monthly_33_2012","fiscal_201710_201711"),
             ("daily_50_2023","fiscal_201710_201711"))}
    roots=[a["output"]["path"] for a in (m43,day,fiscal_report)]
    need(len(set(roots))==3 and all(not Path(a).is_relative_to(b) for a in roots for b in roots if a!=b),
         "Output paths overlap")
    first=host_snapshot()
    time.sleep(3)
    second=host_snapshot()
    hw={}
    for key in ("hw.memsize","hw.logicalcpu","hw.physicalcpu","hw.perflevel0.physicalcpu","hw.perflevel1.physicalcpu","hw.pagesize"):
        hw[key]=int(console(["sysctl","-n",key]))
    same_lock=LANES/"v12-heavy.lock"
    openers=subprocess.run(["lsof","-Fnpc",str(same_lock)],capture_output=True,text=True).stdout
    work=PIPE/"validation/automatic_stage_acceptance_v1/export_work"
    ctrl=HIST.parent/"中控/新中控接手_2026-12-01"
    out={
        "status":"PASS_READ_ONLY_EVIDENCE","representative_completed":[m43,m29,m46,day,fiscal_report],
        "cpu_observations":list(cpu.values()),
        "machine":{"observations":[first,second],"hardware":hw,
                   "short_interval_swap_delta_pages":{k:second["vm_pages"][k]-first["vm_pages"][k] for k in ("Swapins","Swapouts")},
                   "disk_free_bytes":shutil.disk_usage(ROOT).free,"mount_device":ROOT.stat().st_dev},
        "storage":{"prepared_payload_path_counts":{k:len(v) for k,v in files.items()},
                   "pairwise_prepared_payload_path_intersection":common,
                   "intersection_boundary":"prepared payload path set only; pinned public references can be shared read-only",
                   "common_io_device":len({a["output"]["apfs_device"] for a in (m43,day,fiscal_report)})==1,
                   "frozen_monthly_next":pin(future),"daily_approved_board":pin(DAILY_LANE/"BOARD_REGISTRATION.json")},
        "locks":{"production_lock":str(same_lock),"production_lock_dev":same_lock.stat().st_dev,
                 "production_lock_ino":same_lock.stat().st_ino,"observed_open_descriptors":openers,
                 "official_export_lock":str(work/"export.lock"),"official_journal":str(work/"active.json"),
                 "official_ledger_targets":[str(ctrl/name) for name in
                      ("自动财报162阶段验收索引_v1.json","验收记录.jsonl","阶段进度百分比_当前.json")]},
        "limits":{"native_started":False,"heavy_lock_attempted":False,"sqlite_or_formal_write":False,
                  "total_cpu_seconds_retained_for_these_attempts":False,
                  "all_keys_independent_arithmetic":False},
    }
    path=HERE/"RESOURCE_EVIDENCE.json"
    save(path,out)
    print(json.dumps(pin(path),ensure_ascii=False))


if __name__=="__main__":
    main()
