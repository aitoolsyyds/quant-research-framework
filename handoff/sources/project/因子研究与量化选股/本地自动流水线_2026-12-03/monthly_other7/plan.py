"""Planning only. Opens frozen controls and two eligibility-key bitmaps, no quote pages."""
import csv
from datetime import date
import gzip
from io import BytesIO, StringIO
import json
from pathlib import Path
import re

import numpy as np

from common import HERE, MIB, SOURCES, VERSION, publish, read, require, sha, wire


PROJECT = HERE.parents[2]
ROOT = PROJECT / "因子研究与量化选股"
WORK = ROOT / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
CTL = ROOT / "中控/新中控接手_2026-12-01"
controls = {}


def raw(path, pin=None, cap=12*MIB):
    path = Path(path)
    require(path not in controls, "REPEATED_CONTROL_READ")
    actual, payload = read(path, cap)
    if pin:
        require(all(actual[k] == pin[k] for k in ("path","bytes","sha256")), "CONTROL_PIN_DRIFT")
    controls[path] = actual
    require(sum(x["bytes"] for x in controls.values()) <= 192*MIB, "PLAN_CONTROL_CAP")
    return payload


def doc(path, pin=None):
    return json.loads(raw(path, pin))


def normalized_pin(source):
    return {k:source[k] for k in ("path","bytes","sha256")}


def main():
    wr = WORK
    grid_f = wr / "D_其余39来源全期供给盘点_v130/source_schedule.json"
    grid = doc(grid_f)["monthly_grid"]
    axis_root = wr / "A_正式月度61网格与列式原型_v66"
    axis_manifest = doc(axis_root / "delivery_manifest.json")
    axis_pin = next(f for f in axis_manifest["files"] if f["relative_path"] == "eligibility_axes.npz")
    axis = BytesIO(raw(axis_pin["path"], axis_pin))
    c79 = doc(wr / "C_正式MONTH61资格批次轴_v79/axis_recipe.json")
    require(controls[axis_root / "delivery_manifest.json"]["sha256"] == c79["axes_authority"], "OUTPUT_AXIS_AUTHORITY")
    plan_rows = []
    with np.load(axis,allow_pickle=False) as a:
        ids = a["ids"]
        periods = a["periods"].tolist()
        e = a["next_session_eligible"]
        u = a["next_session_unknown"]
        require(len(ids)==21052 and e.shape==u.shape==(192,(len(ids)+7)//8), "QUALIFICATION_CONTROL_SHAPE")
        require(np.all(ids[:-1]<ids[1:]), "QUALIFICATION_NATIVE_AXIS")
        e = np.unpackbits(e,axis=1,bitorder="little")[:,:len(ids)].astype(bool)
        u = np.unpackbits(u,axis=1,bitorder="little")[:,:len(ids)].astype(bool)
    require(periods == [f"{y}{m:02d}" for y in range(2010,2026) for m in range(1,13)]
            and not (e & u).any(), "EXACT_MONTH_AXIS")
    for i,r in enumerate(grid):
        per = periods[i]
        c = c79["clocks"][per]
        eligible = ids[e[i]].tolist()
        unknown = ids[u[i]].tolist()
        require((per,len(eligible),len(unknown),c["score_at"]) ==
                (r["period"],r["eligible"],r["unknown_excluded_from_required_key_axis"],r["score"]), "MONTH_AXIS_DRIFT")
        plan_rows.append(dict(period=per,observation_endpoint=c["observation_endpoint"],
                              modeled_rank_and_score_clock=c["score_at"],actual_publication_at=None,
                              output_eligible=len(eligible),output_native_ids_sha256=sha(wire(eligible)),
                              qualification_unknown_excluded=len(unknown),output_keys=2*len(eligible),
                              reference_scope="OWN_MONTH_COMPLETE_CONDITIONAL_NASDAQ_ORDINARY_POOL",
                              real_compute_enabled=False))
    first = plan_rows[0]
    output = ids[e[0]].tolist()
    unknown = ids[u[0]].tolist()
    d67 = doc(wr/"D_剩余39共享输入适配_v67/readset_metadata_v1.json")
    roster_pin = d67["roster"]
    index_p = Path(roster_pin["path"]).parent/"index.json"
    roster_index = doc(index_p)
    d65_receipt = doc(index_p.parent/"receipt.json")
    require((d65_receipt["roster_bytes"],d65_receipt["roster_sha256"]) == (roster_pin["bytes"],roster_pin["sha256"]),
            "ROSTER_PAYLOAD_RECEIPT")
    row = next(x for x in roster_index["dates"] if any(n["key"]=="DELAYED:201001" for n in x["nodes"]))
    node = next(n for n in row["nodes"] if n["key"]=="DELAYED:201001")
    require(node["known_at"]==first["modeled_rank_and_score_clock"], "FIRST_MONTH_ROSTER_CLOCK")
    # This binary contains derived qualification identities/states and locator sidecars,
    # not quote values. Decode only the axis, dates and state members.
    with np.load(BytesIO(raw(roster_pin["path"],roster_pin)),allow_pickle=False) as a:
        roster_ids = a["native"]
        j = a["date"].tolist().index(row["date"])
        states = a["state"][j]
        require(np.array_equal(np.sort(roster_ids),ids) and set(states.tolist()) == {0,1,2}, "ROSTER_EXACT_AXIS")
        reference = sorted(roster_ids[states==1].tolist())
        ref_unknown = sorted(roster_ids[states==2].tolist())
    require(reference == output and ref_unknown == unknown and len(reference)==row["counts"]["ELIGIBLE"]
            and len(ref_unknown)==row["counts"]["UNKNOWN"], "JANUARY_DELAYED_ROSTER_KEY_MISMATCH")
    alternate = next(x for x in roster_index["dates"] if x["date"]==first["observation_endpoint"])
    require(alternate["counts"]["ELIGIBLE"]==2597, "DISTINCT_MONTH_END_ROSTER")

    old_plan = doc(wr/"C_REAL动态截面34接入_v47/readset_plan.json")
    calendar_pin = next(x for x in old_plan["monthly_readset"] if x["path"].endswith("XNAS_alias_schedule_1971_2026.csv.gz"))
    calendar = list(csv.DictReader(StringIO(gzip.decompress(raw(calendar_pin["path"],calendar_pin)).decode())))
    session_dates = [r["session_date"] for r in calendar]
    require(session_dates == sorted(set(session_dates)), "EXACT_PUBLIC_SESSION_AXIS")
    node_months = [f"{y:04d}{m:02d}" for y in range(2006,2011) for m in range(1,13) if
                   "200612" <= f"{y:04d}{m:02d}" <= "201001"]
    ends = {r[:7].replace("-",""):r for r in session_dates}
    strict_price_months = [p for i,p in enumerate(node_months) if i in (*range(25),*range(31,37))]
    volume_months = node_months[-6:]
    vol_first, vol_last = "2009-08-01", first["observation_endpoint"]
    require([strict_price_months[0],strict_price_months[-1],*volume_months[::5]] ==
            ["200612","200912","200908","201001"], "EXACT_FIRST_MONTH_WARMUP")

    v16_control = doc(CTL/"市场历史V16共享输入有界中控验收_v1.json")
    v16pin = v16_control["A_manifest"]
    v16 = doc(v16pin["path"],v16pin)
    v16pins = [normalized_pin(p) for p in v16["production_files"] if p.get("role")=="CURRENT_COMMITTED_MONTHLY"]
    require(len(v16pins)==64 and sum(x["bytes"] for x in v16pins)==57458366, "V16_MONTHLY_OUTPUT_SET")
    source_index = next(x for x in old_plan["monthly_readset"] if x["path"].endswith("/security_index.csv"))
    old_known_age_upper = normalized_pin(source_index)

    d78=doc(wr/"D_余60桶共享价量实际准备_v78/delivery_manifest.json")
    d77=doc(wr/"D_桶35与44共享价量实际准备_v77/delivery_manifest.json")
    d75=doc(wr/"D_桶00全价量缓存实际准备_v75/consumer_handoff.json")
    a73=doc(wr/"A_首完整桶年共享输入与薄接入_v73/INPUT_DATA_MANIFEST.json")
    rich_pins=d78["completed_cache_manifests"] + [
        p for p in d77["linked_owned_outputs"] if p["path"].endswith("/INPUT_DATA_MANIFEST.json")] + [d75["cache_manifest"]]
    cache={int(re.search(r"bucket_(\d+)_input",p["path"]).group(1)):p for p in rich_pins}
    require(set(cache)==set(range(64))-{8}, "FROZEN_PREPARED_CACHE_AXIS")
    overlay_ids = {x["permaticker"]:x["ordinary_observation_start"] for x in c79["namespace_notes"]}
    require(all(d>vol_last for d in overlay_ids.values()) and not set(overlay_ids)&(set(output)|set(reference)),
            "FIRST_MONTH_OVERLAY_NOT_DISJOINT")
    columns = ["native_security_id","date","volume","field_issue_mask","assumed_available_at","source_namespace_id",
               "carrier_row_group","carrier_physical_ordinal","source_row_id","published_at","available_at"]
    frames, provider = {}, []
    for bucket in range(64):
        if bucket == 8:
            own = a73["input_complete"]
        else:
            pp=cache[bucket]
            own=doc(pp["path"],pp)["input_complete"]
        complete=doc(own["path"],own)
        geo_items=complete["controls"]
        geo=next(x for x in geo_items if x["path"].endswith("/native_index.json"))
        geom=doc(geo["path"],geo)
        require(geom["run_id"]==complete["run_id"] and geom["accepted_range"]==["1997-12-31","2025-12-31"]
                and not geom.get("blocking_input_issues",False) and not geom.get("base_clock_inconsistency_rows",0)
                and not geom.get("native_coverage_unresolved",[]) and not complete.get("native_coverage_unresolved",[]),
                "CACHE_GEOMETRY_GUARD")
        part_pins={x["facts"]["path"]:x["facts"] for x in complete["source_groups"]}
        planned_ids=[n for n in reference if n%64==bucket]
        without=set(complete["natives_without_observations"])
        no_frames=[]
        for native in planned_ids:
            found=geom["observations"].get(str(native))
            if found is None and native not in without:
                no_frames.append(native)
            if found is None:
                continue
            for f in found["windows"]:
                if f["day_end"] < vol_first or f["day_start"] > vol_last:
                    continue
                pp=part_pins[f["path"]]
                require(pp["sha256"] == f["part_sha256"],"PREPARED_FRAME_PARENT_PIN")
                path=Path(f["path"])
                require(path.stat().st_size==pp["bytes"], "METADATA_PREPARED_FILE_SIZE")
                part=frames.setdefault(f["path"],dict(pin=normalized_pin(pp),bucket=bucket,frames=[]))
                part["frames"].append(dict(native=native,row_group=f["cache_row_group"],frame_sha256=f["hash"],
                                          rows_preclip=f["rows"],min_day=f["day_start"],max_day=f["day_end"]))
        provider.append(dict(bucket=bucket,complete=normalized_pin(own),geometry=normalized_pin(geo),
                             reference_native_count=len(planned_ids),unproven_native_count=len(no_frames),
                             unproven_native_ids=no_frames))
    require(sum(p["reference_native_count"] for p in provider)==len(reference), "REFERENCE_BUCKET_COUNTS")
    for part in frames.values():
        part["frames"].sort(key=lambda f:f["row_group"])
        require(len({x["row_group"] for x in part["frames"]})==len(part["frames"]), "FRAMES_ONCE")
    verify_contract = doc(wr/"D_其余63桶价量共享缓存准备_v74/prepared_contract.json")
    require("storage" in verify_contract,"D74_STORAGE_CONTRACT")
    scope = {
        "period":"201001","version":VERSION,"source_ids":SOURCES,"execution_enabled":False,
        "output":{"count":len(output),"native_ids_sha256":sha(wire(output)),"locator":normalized_pin(axis_pin)},
        "reference":{"count":len(reference),"native_ids_sha256":sha(wire(reference)),"locator":normalized_pin(roster_pin),
                     "node":node,"roster_index":controls[index_p],"excluded":row["counts"]["EXCLUDED"],
                     "conditional_unknown_excluded":len(ref_unknown),"alternate_month_end_count":alternate["counts"]["ELIGIBLE"],
                     "equal_to_output_for_this_month_only":True,"independent_reference_proof_required_each_month":True},
        "clocks":{"actual_publication_at":None,"actual_available_at":None,"score":first["modeled_rank_and_score_clock"],
                  "strict_session_price_ready":c79["clocks"]["201001"]["baseline_B53_at"]},
        "calendar":{"pin":normalized_pin(calendar_pin),"months":node_months,"price_terminal_sessions":{p:ends[p] for p in strict_price_months},
                    "volume_sessions":{p:[s for s in session_dates if s[:7].replace("-","")==p] for p in volume_months}},
        "v16_window":{"parts":v16pins,"file_bytes_ceiling":sum(x["bytes"] for x in v16pins),
                      "columns":["permaticker","month","last_observed_date","last_observed_closeadj",
                                 "last_price_is_calendar_final_session","endpoint_source_row_id","endpoint_field_issue_mask",
                                 "assumed_available_at","vendor_observed_month_count","vendor_left_censored"],
                      "counts_asof":"select max cumulative observed-month count with model time no later than score, not IPO or last-observed-calendar age",
                      "price":"strict terminal only; nonterminal last observation cannot substitute",
                      "upper_first_observation_candidate":old_known_age_upper},
        "volume_window":{"provider":provider,"columns":columns,"parts":[frames[p] for p in sorted(frames)],
                         "preflight_file_bytes_ceiling":sum(x["pin"]["bytes"] for x in frames.values()),
                         "frames":sum(len(x["frames"]) for x in frames.values()),
                         "rows_preclip":sum(g["rows_preclip"] for x in frames.values() for g in x["frames"]),
                         "overlay_excluded_by_native_and_date":overlay_ids,
                         "clock":"C86 named assumed_available_at; actual provider fields remain NULL",
                         "required_before_numeric":"footer compressed projection bytes + bound prepared input writer + independently prepared first-month check values"},
        "planning_read_scope":{"controls":len(controls),"bytes":sum(p["bytes"] for p in controls.values()),
                               "numeric_data_body_opens":0,"legacy_output_values_read":0,"actual_factor_calls":0},
    }
    publish(HERE/"first_month_readset.json",scope)
    monthly_keys=sum(r["output_keys"] for r in plan_rows)
    require(monthly_keys==979354,"TWO_SOURCE_FORMAL_AXIS")
    publish(HERE/"formal_schedule.json",dict(version=VERSION, source_ids=SOURCES, periods=plan_rows,
                       actual_numeric_production=False,full_target_security_months=monthly_keys//2,expected_keys=monthly_keys,
                       additional_sources=[
                        {"source":"OSAP:2026.10:FirmAge","remaining":"native observed-month lower/upper and censor, explicit support through 202512; never IPO"},
                        {"source":"OSAP:2026.10:FirmAgeMom","remaining":"complete cross-sectional pool after age and nominal price/source-null eligibility, before momentum finite; extend post-2020 month grid"},
                        {"source":"OSAP:2026.10:MeanRankRevGrowth","remaining":"complete own-node fiscal cohorts, ARY/filing/notice coverage and carry history back through 200401"},
                        {"source":"OSAP:2026.10:RDAbility","remaining":"as-of ARY annual continuity/OLS and own complete revenue-scale cohort, no latest-vintage backfill"},
                        {"source":"OSAP:2026.10:BetaTailRisk","remaining":"extend native FULL market 277→337 months by same quality policy, preserve 120 observed-before-filter/min72/intercept; never use Nasdaq targets as market"}
                       ]))
    publish(HERE/"planning_control_ledger.json",list(controls.values()))
    print(json.dumps({"pid":__import__("os").getpid(),"first_output_count":len(output),"first_reference_count":len(reference),
          "whole_scope_keys":monthly_keys,"volume_files":len(frames),"volume_geometry_frames":scope["volume_window"]["frames"],
          "volume_projected_rows_preclip":scope["volume_window"]["rows_preclip"],"controls":scope["planning_read_scope"]}))


if __name__ == "__main__":
    main()
