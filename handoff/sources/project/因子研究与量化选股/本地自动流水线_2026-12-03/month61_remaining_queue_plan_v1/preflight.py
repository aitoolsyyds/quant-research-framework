"""Read-only MONTH61 continuation and disk-wave planning over frozen controls."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import shutil
import sys

THIS = Path(__file__).resolve().parent
sys.path.insert(0,str(THIS.parent/"month61_autonomous_v1"))
from controls import B101,CTL,MIB,PIPE,PROJ,STATE,doc,need

GIB=1024*MIB
LEGACY=THIS.parent/"month61_autonomous_v1"
FIRST=THIS.parent/"month61_first_batch_adoption_v1"
FIRST_PIN="ebb807c13d74bc76346ff7f36cd0d34b906d551ff0c4652692c0f155e5c2c869"
BASE_PIN="1b621e2dcad625c1438023fa0eb6489c5bb36d7a9ba57dc9742b86e475c17655"
FIRST_SCOPE=(14,2010)
ARCHIVE={(12,2010),(12,2011),(13,2010),(13,2011),(13,2012)}
OVERLAY={(27,2024),(27,2025),(30,2024),(30,2025)}
AXIS={(b,y) for b in range(64) for y in range(2010,2026)}
AFTER_FIRST="wait for terminal successful 19-task receipt and live owner-lock handoff"
BASE_ROUTE="WAIT_B101_EXPECTATION_AND_ADOPTION"
LEGACY_ROUTE="HELD_OLD_PAUSED_WAVE"


class Controls:
    def __init__(self):
        self.cache={}

    def read(self, path, expected=None):
        path=Path(path)
        need(path.is_relative_to(PROJ) and not path.is_relative_to(STATE),"OFFLINE_VERSIONED_CONTROLS_ONLY")
        if path not in self.cache:
            self.cache[path]=doc(path,expected)
        out,pin=self.cache[path]
        need(expected is None or expected==pin or expected==pin["sha256"],"NO_DRIFT_BETWEEN_CONTROL_REFERENCES")
        return out,pin

    def get(self, pin):
        return self.read(pin["path"],pin)[0]

    def summary(self):
        return dict(files=len(self.cache),bytes=sum(ref["bytes"] for _,ref in self.cache.values()))


def scope(row):
    return row["bucket"],row["year"]


def task_name(b,y):
    return f"month61.{b:02}.{y}"


def status_of_pin(ref):
    p=Path(ref["path"])
    need(p.is_absolute() and p.resolve()==p and p.is_relative_to(PROJ) and not p.is_relative_to(STATE) and
         not any("dependency_windows" in part for part in p.parts),"EXACT_SAFE_METADATA_STAT_PATH")
    if not p.is_file():
        return dict(path=str(p),status="missing",expected=ref["bytes"])
    actual=p.stat().st_size
    if actual!=ref["bytes"]:
        return dict(path=str(p),status="size_drift",expected=ref["bytes"],observed=actual)
    return None


def summarize(rows):
    n=Counter(r["route"] for r in rows)
    keys=Counter()
    for r in rows:
        keys[r["route"]]+=r["keys"]
    return {k:dict(bucket_years=n[k],keys=keys[k]) for k in sorted(n)}


def split_axis(inv, axis, first_diff):
    official={(q["bucket"],int(q["year"])):q for q in axis}
    mapped={scope(q):q for q in inv["rows"]}
    need(len(official)==len(axis)==len(mapped)==len(inv["rows"])==1024 and set(official)==set(mapped)==AXIS,
         "EXACT_1024_DISJOINT_FORMAL_AXIS")
    for key,q in mapped.items():
        authority=official[key]
        need((q["keys"],q["full_key_sha256"])==(authority["output_rows"],authority["canonical_key_sha256"]),
             "C79_FORMAL_KEY_OR_HASH_DRIFT")
    need(sum(r["keys"] for r in mapped.values())==29870297 and len(inv["formal_source_ids"])==61 and
         first_diff["formal_scope"]["definitions"]==527 and first_diff["unchanged_count"]==13 and
         set(first_diff["added"])=={task_name(*slot) for slot in ARCHIVE|{FIRST_SCOPE}},"UNCHANGED_SCOPE_AND_FIRST_STAGE")
    need({k for k,v in mapped.items() if v["route"]=="UNBOOKED_COMPLETE_ARCHIVE_CANDIDATE"}==ARCHIVE and
         {k for k,v in mapped.items() if v["route"]=="HELD_OVERLAY_ORDINARY_INPUT"}==OVERLAY,
         "FIRST_STAGE_ARCHIVES_AND_OVERLAY_EXACT_SET")
    return mapped


def prepared_status(c, plan, scheduled):
    b=plan["bucket"]
    manifest=c.get(plan["base_input_manifest"])
    complete=c.get(manifest["input_complete"])
    refs=plan["base_readset"]["parts"]
    expected=plan["base_readset"]["oracle_full_once_prepared_bytes"]
    need(manifest["schema"]=="A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1" and
         manifest["contract"]=="D74_SHARED_BASE_QUOTE_INPUT_V1" and manifest["no_fallback_to_source"] is True and
         manifest["bucket"]==complete["bucket"]==b and manifest["run_id"]==complete["run_id"] and
         manifest["prepared_observation_rows"]==complete["observations"] and
         complete["native_coverage_unresolved"]==[] and complete["public_references"]==plan["base_readset"]["public_reference_pins"]
         and refs==[group["facts"] for group in complete["source_groups"]] and
         sum(p["bytes"] for p in refs)==expected and expected+301548==scheduled["oracle_encoded_upper_bytes"] and
         sum(p["bytes"] for p in complete["public_references"].values())==301548,
         "EXACT_PREPARED_CACHE_MANIFEST_AND_SCOPE")
    issues=[e for ref in [*refs,*complete["public_references"].values(),plan["input_index"]]
            if (e:=status_of_pin(ref)) is not None]
    return dict(bucket=b,status="PREPARED_CACHE_PINS_AND_STAT_PRESENT" if not issues else "PREPARED_CACHE_MISSING_OR_DRIFT",
                base_input_manifest=plan["base_input_manifest"],input_index=plan["input_index"],
                source_metadata_evidence=plan["input_acceptance"],physical_quote_parts=len(refs),
                prepared_bytes_once_per_bucket=expected,public_reference_bytes=301548,
                input_quality_revalidation="unchanged-A92/B101-hash-and-schema-before-use",
                issues=issues)


def verified_oracle(c, bucket, refs, source, rows):
    expected=refs["expected_ready"]
    ready_path=Path(expected["path"])
    home=ready_path.parent
    need(home.name==f"bucket_{bucket:02}" and home.parent.parent==B101 and
         ready_path==home/"EXPECTED_READY.json" and
         Path(refs["input_acceptance"]["path"])==home/"verified_input_v1/input_receipt.json" and
         Path(refs["oracle_scope"]["path"]).parent==CTL,"LEGACY_COMPATIBLE_B101_HANDOFF_ROOT")
    ready=c.get(expected)
    case=c.get(ready["scope"])
    release=c.get(refs["oracle_scope"])
    inp=c.get(refs["input_acceptance"])
    readback=c.get(ready["readback"])
    need(ready["status"]=="EXPECTED_READY" and ready["bucket"]==bucket and
         ready["original_source_opens"]==ready["production_result_opens"]==0 and ready["effects"] is False and
         case["status"]=="A97_PREQUOTE_SCOPE_LOCKED" and case["bucket"]==bucket and
         case["source_readset"]==rows[0]["source_readset"] and case["base_input_manifest"]==source["base_input_manifest"] and
         release["scope"]==ready["scope"] and release["bucket"]==bucket and
         release["status"]=="RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE" and
         release["effects"] is release["original_source_opens"] is release["production_result_opens"] is False and
         inp["scope"]==readback["scope"]==ready["scope"] and
         inp["status"]=="PASS_INPUT_ONLY" and readback["status"]=="PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES" and
         inp["release_sha256"]==readback["release_sha256"]==ready["release_sha256"]==refs["oracle_scope"]["sha256"] and
         inp["D75_manifest_sha256"]==source["base_input_manifest"]["sha256"] and
         ready["independent_samples"]==readback["keys"],"EXACT_PUBLISHED_B101_PROOF")
    members={p["path"]:p for p in ready["files"]}
    need(len(members)==len(ready["files"]) and
         all(Path(p).is_relative_to(home) for p in members),"B101_EXPECTED_MEMBER_CLOSURE")
    oracle_ref=members[str(home/"expected_v1/oracle_receipt.json")]
    oracle=c.get(oracle_ref)
    need(oracle["status"]=="INDEPENDENT_EXPECTATIONS_COMPUTED" and oracle["scope"]==ready["scope"] and
         oracle["release_sha256"]==ready["release_sha256"] and oracle["fixed_tolerance"]=={"abs":1e-12,"rel":1e-10}
         and oracle["keys"]==ready["independent_samples"] and oracle["effects"] is False,
         "FROZEN_B101_ORACLE_STANDARD")
    bodies=(members[str(home/n)] for n in ("verified_input_v1/sample_prefix.parquet","expected_v1/expected_rows.jsonl.gz",
                                           "expected_v1/dependency_nodes.jsonl.gz"))
    issues=[e for ref in bodies if (e:=status_of_pin(ref)) is not None]
    year_refs={}
    for row in rows:
        year=str(row["year"])
        if year not in ready["years"]:
            continue
        r=ready["years"][year]
        expected_scope=(row["keys"],row["full_key_sha256"],row["source_expectation_keys"],row["source_expectation_keys_sha256"])
        need((r["full_keys"],r["full_key_sha256"],r["sample_keys"],r["sample_keys_sha256"])==expected_scope and
             year not in {str(y) for y in ready["pending_overlay_years"]} and row["overlay_keys"]==0 and
             sum(r["states"].values())==r["sample_keys"] and r["states"]==readback["states_by_year"][year],
             "EXACT_B101_SAMPLE_AND_FORMAL_SCOPE")
        if not issues:
            year_refs[row["year"]]=refs
    return year_refs,issues


def wave_budget(free,limits,wave_limit,projection,prepare_job=None):
    need(type(free) is int and free>=0 and type(wave_limit) is int and wave_limit>0,"INTEGER_DISK_BUDGET")
    detached=limits["classes"]
    production=detached["month"]["output_bytes"]
    comparison=detached["month61_comparison"]["output_bytes"]
    log=limits.get("log_bytes",MIB)
    floor=limits["min_free_disk_bytes"]
    concurrent=limits["production_slots"]*production+limits["comparison_slots"]*comparison
    fixed_bookkeeping=64*MIB
    archive_recheck=len(ARCHIVE)*(comparison+log)
    annual_retention=production+2*comparison+4*log+8*MIB
    oracle_retention=256*MIB+4*log
    hard=min(wave_limit,2*GIB)
    capacity=max(0,min(hard,free-floor-concurrent-fixed_bookkeeping))
    base_run_room=max(0,capacity-archive_recheck)
    run_count=min(len(projection),base_run_room//annual_retention)
    lead=[]
    if prepare_job and not run_count and capacity>=oracle_retention:
        lead=[prepare_job]
    return dict(free_bytes_in_snapshot=free,reserve_floor_bytes=floor,concurrent_reservation_bytes=concurrent,
                bookkeeping_allowance_bytes=fixed_bookkeeping,configured_wave_ceiling_bytes=hard,
                next_wave_discretionary_bytes=capacity,archive_replay_retention_reserve_bytes=archive_recheck,
                new_annual_retention_charge_bytes=annual_retention,one_oracle_bucket_charge_bytes=oracle_retention,
                post_handoff_compute_candidates=[q["id"] for q in projection[:run_count]],
                post_handoff_prepare_candidates=lead,current_launch_count=0,
                rules=["re-stat output volume before each wave and each resumed attempt",
                       "split by retained bytes, not number completed previously",
                       "reserve each extant archive comparison for each scheduler restart",
                       "rerun of requested interruptions is charged separately, retain old attempt evidence",
                       "request additional usable volume only when measured available bytes cannot support another wave"])


def external_oracle_catalog(c,path,digest,buckets):
    if path is None:
        need(digest is None,"ORACLE_CATALOG_SHA_WITHOUT_PATH")
        return {}
    need(path.is_relative_to(PIPE) and not path.is_relative_to(STATE) and digest is not None,
         "EXPLICIT_OFFLINE_ORACLE_CATALOG_PIN")
    catalog,_=c.read(path,digest)
    need(catalog["status"]=="MONTH61_IMMUTABLE_ORACLE_METADATA_CATALOG" and catalog["effects"] is False,
         "ORACLE_CATALOG_ONLY_METADATA")
    mapped={}
    for item in catalog["buckets"]:
        bucket=item["bucket"]
        need(bucket in buckets and bucket not in (12,13) and bucket not in mapped,"UNKNOWN_OR_DUPLICATE_EXTRA_ORACLE_BUCKET")
        pins=item["proof"]
        need(set(pins)=={"expected_ready","input_acceptance","oracle_scope"},"EXACT_ORACLE_PROOF_FIELDS")
        mapped[bucket]=pins
    return mapped


def preflight(*,free=None,wave_limit=2*GIB,catalog=None,catalog_sha=None):
    c=Controls()
    base,base_pin=c.read(LEGACY/"PUBLIC_PLAN_READY.json",BASE_PIN)
    inv=c.get(base["inventory"])
    first,first_pin=c.read(FIRST/"delivery_manifest.json",FIRST_PIN)
    first_diff=c.get(first["identity_diff"])
    first_meta=c.get(c.get(first["binding"])["metadata_preflight"])
    official=c.get(inv["formal_axis"])
    mapped=split_axis(inv,official,first_diff)
    need(first["actual_state_modified"] is first["adopted"] is first["effects"] is False and
         first_meta["full_keys"]==32513 and first_meta["prespecified_keys"]==1464,
         "FIRST_STAGE_PREVIEW_NO_ACTUAL_ACTIVATION")

    old_index=c.get(inv["legacy_paused_release_index"])
    schedule=c.get(inv["a97_schedule"])
    scheduled={b["bucket"]:b for b in schedule["buckets"]}
    relevant={b for b,y in mapped if mapped[b,y]["route"]!="ACCEPTED_EXISTING_NO_RECOMPUTE"}
    old={b:{dst:old_index[src][str(b)] for dst,src in (
        ("expected_ready","bucket_independent_expected_ready"),("input_acceptance","bucket_independent_input_acceptance"),
        ("oracle_scope","bucket_independent_oracle_release"))} for b in (12,13)}
    extra=external_oracle_catalog(c,catalog,catalog_sha,relevant)
    base_by_bucket={}
    proofs={}
    proof_gaps={}
    for b in sorted(relevant):
        row_schedule=scheduled[b]
        source=c.get(row_schedule["readset"])
        base_by_bucket[b]=prepared_status(c,source,row_schedule)
        if b in old or b in extra:
            ordinary=[r for (bk,_),r in mapped.items() if bk==b and not r["overlay_keys"] and scope(r)!=FIRST_SCOPE]
            by_year,proof_gaps[b]=verified_oracle(c,b,(old|extra)[b],source,ordinary)
            proofs.update({(b,y):p for y,p in by_year.items()})

    jobs=[]
    only_missing={}
    candidate_ready=[]
    legacy_partial=[]
    overlay_slots=[]
    for key,r in sorted(mapped.items()):
        b,y=key
        rid=task_name(b,y)
        original=r["route"]
        status=original
        supply=base_by_bucket.get(b)
        route=original
        proof=proofs.get(key)
        if original=="ACCEPTED_EXISTING_NO_RECOMPUTE":
            route="accepted_existing"
        elif key in ARCHIVE:
            route="first19_archive_check"
        elif key==FIRST_SCOPE:
            route="first19_checkpoint"
        elif original==LEGACY_ROUTE:
            route="legacy_to_disjoint_checkpoint"
            status="prepared_and_oracle_present_transfer_unadopted" if proof and not supply["issues"] else "missing_or_drifted_input"
            if r["legacy_start_evidence"]:
                legacy_partial.append(dict(id=rid,**r["legacy_start_evidence"]))
        elif key in OVERLAY:
            route="mixed_overlay_deferred"
            status="base_present_overlay_candidate_unadopted"
            overlay_slots.append(dict(id=rid,annual_keys=r["keys"],candidate_sensitive_keys=r["overlay_keys"],
                                       ordinary_keys=r["keys"]-r["overlay_keys"],predeclared_samples=r["source_expectation_keys"]))
        else:
            need(original==BASE_ROUTE,"UNSUPPORTED_SOURCE_ROUTE")
            route="ordinary_checkpoint"
            if supply["issues"]:
                status="missing_or_drifted_prepared_cache"
            elif proof:
                status="ordinary_inputs_present_wait_first_stage"
            else:
                status="only_B101_independent_expectations_missing"
                only_missing.setdefault(b,[]).append(y)
        future_output=(str(LEGACY/"runs"/rid) if route in {"legacy_to_disjoint_checkpoint","ordinary_checkpoint"} else None)
        out=dict(id=rid,bucket=b,year=y,route=route,normalized_status=status,keys=r["keys"],
                 formal_key_sha256=r["full_key_sha256"],sample_keys=r["source_expectation_keys"],
                 sample_key_sha256=r["source_expectation_keys_sha256"],source_readset=r["source_readset"],
                 adoption_needed=route!="accepted_existing",currently_eligible_to_launch=False,proof=proof,
                 prepared_bound_upper=r["prepared_bound_upper"],planned_output=future_output)
        jobs.append(out)
        if route in {"legacy_to_disjoint_checkpoint","ordinary_checkpoint"} and proof and not supply["issues"]:
            candidate_ready.append(out)
    counts=summarize(jobs)
    need(sum(x["bucket_years"] for x in counts.values())==1024 and
         sum(x["keys"] for x in counts.values())==29870297 and
         counts["accepted_existing"]=={"bucket_years":224,"keys":6605934} and
         counts["first19_archive_check"]=={"bucket_years":5,"keys":107787} and
         counts["first19_checkpoint"]=={"bucket_years":1,"keys":32513} and
         counts["legacy_to_disjoint_checkpoint"]=={"bucket_years":27,"keys":704062} and
         counts["ordinary_checkpoint"]=={"bucket_years":763,"keys":22293670} and
         counts["mixed_overlay_deferred"]=={"bucket_years":4,"keys":126331},"EXACT_CONTINUATION_ARITHMETIC")
    need(sum(o["candidate_sensitive_keys"] for o in overlay_slots)==2318 and
         sum(o["ordinary_keys"] for o in overlay_slots)==124013,"MIXED_OVERLAY_KEY_INTERSECTION")
    overlay=schedule["overlay_unreleased"]
    overlay_commit=c.get(overlay["commit"])
    may_use=overlay["candidate_existing_overlay_payload"]
    overlay_status=status_of_pin(may_use)
    need(overlay["status"]=="CANDIDATE_DUAL_NAMESPACE_COMPOSITION_UNRELEASED" and
         overlay["candidate_prepared_rows"]==778 and overlay["natives"]==[641563,641950] and overlay_commit is not None,
         "FROZEN_OVERLAY_CANDIDATE_ONLY")

    prep=[]
    for b,years in sorted(only_missing.items()):
        basis=scheduled[b]["readset"]
        prep.append(dict(bucket=b,years=years,source_readset=basis,missing_input="independent B101 expected/readback only",
             verified_read_once_upper_bytes=scheduled[b]["oracle_encoded_upper_bytes"],
             key_count=sum(mapped[b,y]["keys"] for y in years),
             samples=sum(mapped[b,y]["source_expectation_keys"] for y in years),
             preserve_existing_ready_for_excluded_years=[2010] if b==14 else []))
    possible=[j for j in candidate_ready if j["route"]=="ordinary_checkpoint"]
    legacy_possible=[j for j in candidate_ready if j["route"]=="legacy_to_disjoint_checkpoint"]
    fixed=first_diff["resource_limits"]
    need((fixed["production_slots"],fixed["comparison_slots"],fixed["memory_budget_bytes"],fixed["min_free_disk_bytes"])==
         (2,1,9*GIB,8*GIB),"UNCHANGED_EXISTING_SHARED_LIMITS")
    f=free if free is not None else shutil.disk_usage(PIPE).free
    budget=wave_budget(f,fixed,wave_limit,possible,prep[0] if prep else None)
    legacy_budget=wave_budget(f,fixed,wave_limit,legacy_possible)
    continued=[j for j in jobs if j["route"] in {"legacy_to_disjoint_checkpoint","ordinary_checkpoint"}]
    return dict(status="READ_ONLY_MONTH61_CONTINUATION_PREFLIGHT_NOT_ADOPTED",stage="calculation_correctness_only",
        effects=False,real_runs_started=0,live_state_reads=0,accepted_scope_changed=False,
        immutable_basis=dict(public_plan=base_pin,inventory=base["inventory"],first19_candidate=first_pin,axis=inv["formal_axis"],
                             prepared_schedule=inv["a97_schedule"]),formal_scope=dict(definitions=527,sources=61,bucket_years=1024,keys=29870297),
        coverage=counts,after_first19_projection=dict(bucket_years=230,keys=6746234),
        remaining_after_first19_projection=dict(bucket_years=794,keys=23124063,ordinary_and_transfer=790,mixed_overlay=4),
        archive_and_first19_exclusions=sorted(task_name(*k) for k in ARCHIVE|{FIRST_SCOPE}),
        prepared_cache=list(base_by_bucket.values()),oracle_input_groups=prep,oracle_file_issues=proof_gaps,
        legacy_transfer=dict(prerequisites=[AFTER_FIRST,"single explicit legacy wave retirement, no SIGCONT",
                          "new owner output and exact task IDs, no partial migration without verified identity",
                          "versioned dispatcher admits 27 exact rows after verifying legacy retirement"],
           frozen_partial_evidence=legacy_partial,ready_with_existing_oracle=len(legacy_possible),
           eligible_after_retirement_only=legacy_budget["post_handoff_compute_candidates"]),
        overlay=dict(affected=overlay_slots,payload_pin=may_use,candidate_stat_issue=overlay_status,native_ids=overlay["natives"],
           data_ready=False,required="verify mixed carrier identity and clocks, prove an exact independent route for the four annual envelopes"),
        resource_snapshot=dict(global_limits=fixed,wave=budget,
           widest_base_per_annual_encoded_plus_decoded_bound=max(j["prepared_bound_upper"] for j in continued),
           remaining_base_aggregate_read_upper_bytes=sum(j["prepared_bound_upper"] for j in continued),
           missing_oracle_once_encoded_upper_bytes=sum(j["verified_read_once_upper_bytes"] for j in prep),
           conservative_full_base_retention_not_guaranteed_bytes=len(continued)*budget["new_annual_retention_charge_bytes"]+
                len(prep)*budget["one_oracle_bucket_charge_bytes"],
           historical_A97_nonbinding_capacity_scenarios=schedule["resource_limits"]["future_storage_low_high_stress_bytes"],
           overlay_end_to_end_storage_bound=None),
        metadata_control_reads=c.summary(),jobs=jobs)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--free-bytes",type=int,help="Synthetic capacity for planning; otherwise local volume available bytes")
    parser.add_argument("--wave-ceiling-bytes",type=int,default=2*GIB)
    parser.add_argument("--oracle-catalog",type=Path)
    parser.add_argument("--oracle-catalog-sha256")
    args=parser.parse_args()
    bypassed=[]
    def audit(event,params):
        if event!="open" or not isinstance(params[0],(str,bytes,os.PathLike)):
            return
        name=Path(os.fsdecode(params[0])).absolute()
        if name.is_relative_to(PROJ) and (name.is_relative_to(STATE) or
           any("dependency_windows" in part for part in name.parts) or
           params[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC) or
           name.suffix in {".parquet",".jsonl",".gz",".zip",".npz",".arrow",".csv",".bin",".sqlite3",".pkl"}):
            bypassed.append(str(name))
            raise ValueError("READ_ONLY_METADATA_PREFLIGHT:"+str(name))
    sys.addaudithook(audit)
    report=preflight(free=args.free_bytes,wave_limit=args.wave_ceiling_bytes,
                     catalog=args.oracle_catalog,catalog_sha=args.oracle_catalog_sha256)
    need(not bypassed,"PREFLIGHT_BODY_OR_LIVE_STATE_ATTEMPT")
    print(json.dumps(report,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False))


if __name__=="__main__":
    main()
