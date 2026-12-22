"""Read current formal coverage and locate the earliest released ordinary MONTH61 year."""
from collections import Counter
import json
from pathlib import Path
import sys

import recovery

HERE=Path(__file__).resolve().parent
SCOPE=recovery.SCOPE
AUDIT=recovery.HIST/"month61_remaining_failure_audit_20261204_v2/AUDIT.json"
NODES=recovery.GC/"NODE_MANIFEST.json"
YEAR_LIMIT=2012


def run():
    t=recovery.adapter()
    doc,need,pin,checked=t["doc"],t["need"],t["pin"],t["checked"]
    inv=t["INVENTORY"]
    inventory=doc(inv)
    _,current=t["reconcile"](SCOPE,inventory)
    accepted=set(current["accepted_scopes"])
    audit=doc(AUDIT)
    released=set(audit["resource_bucket_deferred_unattempted"])
    old_nodes={n["scope"]:n for n in doc(NODES)["jobs"]}
    candidates=[]
    early=[]
    ready_cache={}
    all_partial=doc(HERE/"EXISTING_PRODUCTION_AUDIT.json")
    partial={d["scope"]:d for d in all_partial["other_retained_partial_controls"]}
    complete={d["scope"]:d for d in all_partial["read_only_adoption_candidates"]}
    lane_holds={}
    rows=sorted(inventory["rows"],key=lambda x:(x["year"],x["bucket"]))
    for r in rows:
        year,bucket=r["year"],r["bucket"]
        scope=f"month61.{bucket:02d}.{year}"
        if scope in accepted or year>YEAR_LIMIT:
            continue
        owns=[str(p) for p in t["historical_paths"](scope) if p.exists()]
        earlier=r["route"]=="WAIT_B101_EXPECTATION_AND_ADOPTION" and r["overlay_keys"]==0
        location=recovery.HIST/"month61_remaining_preparation"/f"bucket_{bucket:02d}"/"EXPECTED_READY.json"
        if location not in ready_cache:
            ready_cache[location]=doc(location) if location.is_file() else {}
        frozen=ready_cache[location].get("years",{}).get(str(year),{})
        exact=(frozen.get("full_keys"),frozen.get("full_key_sha256"),frozen.get("sample_keys"),
               frozen.get("sample_keys_sha256"))==(r["keys"],r["full_key_sha256"],r["source_expectation_keys"],
                                                   r["source_expectation_keys_sha256"])
        item={"scope":scope,"full_keys":r["keys"],"frozen_B_match":exact,"old_output_or_native_paths":owns,
              "historical_deferred_release":scope in released,"structural_route":r["route"]}
        if scope in partial:
            p=partial[scope]
            item["archived_partial"]={"matched_keys":p["matched_structural_keys"],"missing_parts":p["missing_parts"]}
        if scope in complete:
            item["status"]="EXISTING_COMPLETE_REQUIRES_SEPARATE_OR_ALREADY_PENDING_ADOPTION"
        elif owns:
            item["status"]="OLD_OUTPUT_OR_NATIVE_ATTEMPT_ALREADY_OWNS_SCOPE"
        elif not earlier or not exact or scope not in old_nodes:
            item["status"]="NO_MATCHING_ORDINARY_FROZEN_NATIVE_CONTRACT"
        elif scope not in released:
            item["status"]="NO_RELEASE_FROM_OLD_QUEUE_PROVEN"
        else:
            if bucket not in lane_holds:
                lane_holds[bucket]=[(f,x) for f in sorted((recovery.LANE/"lane_results").glob("lane*.json"))
                                    for x in doc(f) if x["bucket"]==bucket]
            per_bucket=lane_holds[bucket]
            need(len(per_bucket)==1,"Released bucket does not have one lane terminal")
            path,x=per_bucket[0]
            tstop=doc(checked(x["receipt"]))
            need(x["status"]=="BUCKET_RESOURCE_STOP_PRESERVED_OTHER_BUCKETS_INDEPENDENT"
                 and tstop["status"]=="PARTIAL_STOPPED_FOR_REVIEW"
                 and scope not in tstop["completed"]+tstop["failed"],"Candidate deferred lane history differs")
            item["status"]="EXACT_RELEASED_UNOWNED"
            item["frozen_B_expectation"]=pin(location)
            item["earlier_terminal"]=x["receipt"]
            item["lane_outcome"]=pin(path)
            item["frozen_original_runtime_node"]=old_nodes[scope]["node"]
            checked(item["frozen_original_runtime_node"])
            candidates.append(item)
        early.append(item)
    need(len(candidates)==1 and candidates[0]["scope"]==SCOPE,
         "Current live backlog no longer supports the selected earliest candidate")
    return {
        "scope":SCOPE,"status":"EARLIEST_VERIFIED_ORDINARY_RELEASED_YEAR",
        "checked_through_calendar_year":YEAR_LIMIT,"official_totals":current["axis"],
        "formal_snapshot":{"events":current["events"],"progress":current["progress"]},
        "source_controls":{"frozen_inventory":pin(inv),"released_audit":pin(AUDIT),"runtime_registry":pin(NODES),
                           "fresh_complete_and_partial_scan":pin(HERE/"EXISTING_PRODUCTION_AUDIT.json")},
        "unposted_early_rows":early,"by_year":{
            str(y):dict(Counter(r["status"] for r in early if r["scope"].endswith(str(y))))
            for y in range(2010,YEAR_LIMIT+1)},
        "chosen":candidates[0],
        "selection_boundary":"Calendar-year order across unposted inventory. Native exact permission, frozen same-year B, released historic queue and no old native output are all needed for a separate future production take.",
    }


if __name__=="__main__":
    task=recovery.adapter()
    p=HERE/"EARLIEST_YEAR_AUDIT.json"
    task["save"](p,run())
    print(json.dumps(task["pin"](p),ensure_ascii=False))
