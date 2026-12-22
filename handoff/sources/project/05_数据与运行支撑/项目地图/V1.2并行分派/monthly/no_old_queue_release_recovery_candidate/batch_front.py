"""Read the original lane ownership for all 288 already frozen bucket-years."""
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parent))
import preflight as P


def scan():
    census = P.pin(P.CENSUS)
    P.need(census["sha256"] == P.CENSUS_SHA,"EXACT_ROOT_288_CENSUS_REQUIRED")
    prior = P.exact(census)
    fresh = P.load(P.FRESH/"run.py",P.FRESH_SHA,"_monthly_288_original_front_route")
    plan, _ = fresh.manifest()
    groups = {}
    for lane in plan["lanes"]:
        name=lane["id"]
        dispatch=P.pin(P.FRESH/f"ROOT_{name}_DISPATCH.json")
        request=P.exact(dispatch)
        pid=request["pid"]
        starts=list((P.FRESH/"attempts").glob(f"{name}_*_{pid}/STARTED.json"))
        start_path,=starts
        start=P.pin(start_path)
        original=P.exact(start)
        P.need(original["lane"] == request["lane"] == lane and original["pid"] == pid,"ORIGINAL_ROOT_LANE_ASSIGNMENT_DRIFT")
        live=P.active_original_identity(pid,original["identity"],fresh.M.process_identity)
        observed=subprocess.run(["/bin/ps","-ww","-o","pid,ppid,pgid,stat,lstart","-p",str(pid)],
                                capture_output=True,text=True,timeout=5)
        P.need(observed.returncode in (0,1),"ACTUAL_LANE_PS_UNAVAILABLE")
        ids=observed.stdout.splitlines()
        jobs=[j["scope"] for j in plan["jobs"] if j["scope"] in prior["records"]
              and int(j["scope"].split(".")[1]) in lane["buckets"]]
        records=P.pin(P.FRESH/f"lane_results/{name}.json")
        done=[row["bucket"] for row in P.exact(records)]
        P.need(not set(done)&{int(s.split(".")[1]) for s in jobs},"OLD_ROUTER_HAS_NEW_BUCKET_TERMINAL_RECHECK_CENSUS")
        lease=P.FRESH/"lane_leases"/f"{name}.lock"
        groups[name]={"bucket_years":len(jobs),"keys":sum(prior["records"][s]["keys"] for s in jobs),
            "frozen_scope_order":jobs,"current_original_process_identity_matches":live,
            "current_ps":ids[-1].strip() if len(ids)>1 else None,"current_old_lease_pids":P.openers(lease),
            "old_start":start,"old_dispatch":dispatch,"old_persisted_outcomes":records,"persisted_buckets":done,
            "old_whole_lane_terminal":P.pin(start_path.with_name("TERMINAL.json")) if start_path.with_name("TERMINAL.json").is_file() else None}
    scope=sum(x["bucket_years"] for x in groups.values())
    keys=sum(x["keys"] for x in groups.values())
    P.need((scope,keys)==(288,8496690),"CENSUS_DISTRIBUTION_DRIFT")
    return {"status":"ACTUAL_FROZEN_288_SCOPE_ROUTE_READBACK_NO_NEW_ORDER","scope_count":scope,"keys":keys,
            "original_census":census,"old_lanes":groups,"production_started":False,"production_lock_opened":False,
            "shared_written":False,"formal_credit":0}


if __name__=="__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    P.readonly()
    print(json.dumps(scan(),ensure_ascii=False,indent=2))
