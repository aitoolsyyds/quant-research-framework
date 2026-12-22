"""Plan bucket 00 from the pinned C79 axis and D75 metadata; never read factor values."""
import ast
from collections import Counter
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
from fractions import Fraction
import re
import shutil
import sys


HERE = Path(__file__).resolve().parent
NUM = HERE.parent
A91 = NUM / "A_MONTH61余63桶正式计划_v91"
A92 = NUM / "A_MONTH61通用富缓存与空历史修复_v92"
A93 = NUM / "A_MONTH61桶00三年实际核算_v93"
B71 = NUM / "B_跨期独立预期_2015_2025_v71"
PRODUCED = {2010, 2015, 2025}
YEARS = sorted(set(range(2010, 2026)) - PRODUCED)
READS = {}


def wire(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      allow_nan=False).encode()


def read(path, expected=None):
    path=Path(path)
    if path in READS:
        data,ref=READS[path]
    else:
        data=path.read_bytes()
        ref=dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest())
        READS[path]=(data,ref)
    if isinstance(expected,str):
        assert ref["sha256"]==expected,path
    elif expected is not None:
        assert ref==expected,path
    return data,ref


def doc(path,expected=None):
    return json.loads(read(path,expected)[0])


def member(path,manifest):
    item=next(x for x in manifest["files"] if x.get("relative_path")==path.name or x.get("path")==str(path))
    return read(path,item["sha256"])


def save(name,value):
    path=HERE/name
    raw=wire(value)+b"\n"
    with path.open("xb") as file:
        file.write(raw)
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def sample_functions():
    manifest=doc(B71/"delivery_manifest.json","028886b8924165630b89b77d2041b0bbf4b5e0435d44d371c4f4fb5873143d42")
    body,pin=member(B71/"freeze_scope.py",manifest)
    tree=ast.parse(body)
    functions=[node for node in tree.body if getattr(node,"name",None) in {"choose","scope_keys"}]
    assert len(functions)==2
    ns={"date":date}
    exec(compile(ast.Module(body=functions,type_ignores=[]),str(B71/"freeze_scope.py"),"exec"),ns)
    return ns["choose"],ns["scope_keys"],pin


def select_year(plan,recipe,index,transitions,choose,scope_keys):
    scope=plan["exact_scope"]
    picks={}
    used_stress=set()
    caps={}
    membership={}
    early=[]
    for month,ids in scope["membership"].items():
        end=recipe["clocks"][month]["observation_endpoint"]
        candidates=[choose(month,n,index,transitions[month],end) for n in ids]
        control,*others=candidates
        ranking=lambda q:(not q["transition"],q["endpoint_evidence"]!="OUTSIDE_ALL_OBSERVED_WINDOWS",
                          q["elapsed_calendar_span_days"],q["native"])
        eligible=[q for q in others if q["native"] not in used_stress]
        stress=min(eligible,key=ranking) if eligible else None
        selected=[control]+([stress] if stress else [])
        if stress:
            used_stress.add(stress["native"])
        mandatory=[q for q in candidates if q["earliest_observation_in_prefix"] is None]
        early.extend(mandatory)
        additional=[q for q in mandatory if q["native"] not in {x["native"] for x in selected}]
        selected.extend(additional)
        picks[month]=dict(observation_endpoint=end,score_at=recipe["clocks"][month]["score_at"],
                          control=control,stress=stress,additional=additional)
        membership[month]=sorted(q["native"] for q in selected)
        for q in selected:
            n=q["native"]
            caps[n]=max(caps.get(n,"1997-12-31"),end)
    sample=scope_keys(membership,scope["source_ids"])
    return dict(year=scope["year"],full_keys=scope["keys"],full_key_sha256=scope["canonical_keys_sha256"],
                picks=picks,missing_second_slots=[m for m,q in picks.items() if q["stress"] is None],
                reference_monthly_axes={m:recipe["clocks"][m] for m in membership},
                selected_native_caps=caps,sample_keys=len(sample),sample_keys_sha256=sha256(wire(sample)).hexdigest(),
                sample=sample,early_no_history_cases=early)


def union_frames(batches,index,groups):
    endpoint={}
    for batch in batches:
        for native,cap in batch["selected_native_caps"].items():
            endpoint[native]=max(cap,endpoint.get(native,"1997-12-31"))
    frames={}
    for native,cap in sorted(endpoint.items()):
        for w in index["observations"][str(native)]["windows"]:
            if w["day_start"]>cap:
                continue
            path=w["path"]
            rg=w["cache_row_group"]
            assert (path,rg) not in frames and w["part_sha256"]==groups[path]["sha256"]
            frames[path,rg]=dict(native=native,cap=cap,rows_before_clipping=w["rows"],frame_hash=w["hash"],
                                 row_group=rg,source_group=w["source_group"])
    parts=[dict(pin=groups[path],exact_row_groups=[v for (p,_),v in sorted(frames.items()) if p==path])
           for path in sorted({p for p,_ in frames})]
    return parts,endpoint,len(frames),sum(k["rows_before_clipping"] for k in frames.values())


def timings(previous):
    rows=[]
    union={}
    for b in previous["batches"]:
        inv=doc(b["native_invocation"]["path"],b["native_invocation"])
        scheduler=doc(b["native_scheduler_receipt"]["path"],b["native_scheduler_receipt"])
        usage=inv["owned_native_events"]
        distinct={(e["path"],e["cache_rg"]):e for e in usage}
        union.update(distinct)
        extra={col:sum(e[col] for e in usage)-sum(e[col] for e in distinct.values())
               for col in ("encoded_body_bytes","bytes_arrow","observed_rows")}
        rows.append(dict(bucket=0,year=b["year"],keys=b["actual_keys"],parts=len(b["commits"]),
                         pid=b["pid"],native_exit=b["native_exit"],calculation_wall_s=inv["wall_s"],
                         native_scheduler_wall_s=scheduler["wall_s"],peak_rss_bytes=inv["peak_rss_bytes"],
                         cpu_user_s=None,cpu_system_s=None,native_context_calls=inv["counts"]["engine_native_calls"],
                         prepared_frame_reads=len(usage),distinct_prepared_frames=len(distinct),
                         owned_cache_encoded_bytes_including_footer=inv["owned_cache_encoded_bytes"],
                         owned_cache_decoded_arrow_bytes=inv["owned_cache_arrow_bytes"],
                         duplicate_within_year=extra,output_bytes=b["output_pinned_bytes"],invocation=b["native_invocation"]))
    older_specs=(
        (2010,NUM/"A_首桶全年真实核算_v79/native_run.log","98dcc328b8f71a7709372fb91c04fdcde5a38c2b4619eb83ed0e38888c588a84"),
        (2015,NUM/"A_MONTH61跨期真实重启_v83/native_2015.log","847f640503fa26bc0e10fc2376a3b79b831ca43fcc0a6878f8474590b7019967"),
        (2025,NUM/"A_MONTH61跨期真实重启_v83/native_2025.log","6bee508a45a32670203d98aed096537ae1f4823fce3123559c650fa9439d1afa"))
    cpu=[]
    for year,path,expected in older_specs:
        raw,pin=read(path,expected)
        log=raw.decode()
        real,user,system=map(float,re.search(r"([\d.]+) real\s+([\d.]+) user\s+([\d.]+) sys",log).groups())
        rss=int(re.search(r"^\s*(\d+)\s+maximum resident set size\s*$",log,re.M).group(1))
        cpu.append(dict(bucket=8,year=year,real_s=real,cpu_user_s=user,cpu_system_s=system,
                        mean_effective_cores=(user+system)/real,peak_rss_bytes=rss,old_native_log=pin))
    return dict(A93_bucket00=rows,existing_bucket08_process_cpu=cpu,
                bucket00_distinct_native_frames_across_three_actual_years=len(union),
                bucket00_duplicate_frame_reads_across_and_within_years=sum(x["prepared_frame_reads"] for x in rows)-len(union),
                phase_cpu_or_wall_breakdown_for_decode_formula_codec=None,new_benchmark_runs=0,
                interpretation="Repeated frame bytes and decoded Arrow bytes are measured. Candidate formulas, "
                "A92 full rich verification/projection and codec packing/physical readback share one timer. "
                "Elapsed stage percentages and largest time cost are unknown.")


def main():
    a91_manifest=doc(A91/"delivery_manifest.json","6a1a28d5b9a803ccaa72098b1609297f21ffcd926aa5939861c9c59f7ce7e3f8")
    catalog=json.loads(member(A91/"bucket_year_catalog.json",a91_manifest)[0])
    inputs=json.loads(member(A91/"bucket_inputs.json",a91_manifest)[0])["inputs_by_bucket"]["0"]
    a92_manifest=doc(A92/"delivery_manifest.json","b66e1b4c357034adbff0b8682d250e944748f03451f6149e47bb6255bb4c0887")
    template=json.loads(member(A92/"bucket00_release_templates.json",a92_manifest)[0])["runs"][0]
    for name in ("thinrunner.py","batch_axis.py","runtime_config.json","commit_guard.py","frozen_a73.py"):
        member(A92/name,a92_manifest)
    sys.path.insert(0,str(A92))
    import batch_axis as ax
    import thinrunner as runner
    loaded=ax.authority()
    recipe,summaries,natives,flags,_,_=loaded
    upstream={b["year"]:b for b in catalog["jobs"] if b["bucket"]==0}
    assert sum(summaries[0,y]["output_rows"] for y in PRODUCED)==88328
    rx=runner.Inputs()
    _,_,projection,_,_,rich=runner.frozen_context(rx)
    engine=runner.calculation_engine(rx,runner.CALC_ART)
    assert set(engine.catalog)==set(recipe["source_ids"])
    native_contract=engine.api.code.month_units.sources
    roles={source:dict(family=c["family"],native_unit=native_contract.get(source,{}).get("native_unit"),
                       output_unit=c["unit"],source_version=c["source_version"],
                       project_version=c["project_version"],parameters=c["parameters"],
                       input_role_units=native_contract.get(source,{}).get("input_role_units"),
                       raw_kind=c["kind"]) for source,c in sorted(engine.catalog.items())}
    assert len(native_contract)==56 and len(roles)==61
    role_ref=save("source_unit_contract.json",dict(sources=roles,scope="Loaded literal A92 runtime contracts. "
        "REFERENCE5 uses its already-bound output units and has no entry in the MONTH56 translator.",
        bound_technical_versions=engine.bindings))
    choose,scope_keys,sample_source=sample_functions()
    groups={}
    planned=[]
    samples=[]
    first={}
    index=None
    references=None
    transitions={m:set(natives[(natives%64==0)&(flags["transition"][i]==1)].tolist())
                 for i,m in enumerate(ax.MONTHS)}
    for year in YEARS:
        plan=ax.formal_plan(0,year,loaded)
        scope=plan["exact_scope"]
        matched=runner.staged_phase_axis(plan)
        assert len(matched)==upstream[year]["expected_keys"] and scope["canonical_keys_sha256"]==upstream[year]["expected_key_sha256"]
        allowed=set()
        complete,index_source,_,actual_schema=runner.prepared_metadata(
            rx,inputs["manifest"],scope,projection.SCHEMA,rich,allowed)
        assert actual_schema.equals(rich,check_metadata=True) and len(actual_schema)==37
        if index is None:
            assert complete["candidate_natives"]==329 and complete["observations"]==704361
            index=index_source
            groups={g["facts"]["path"]:g["facts"] for g in complete["source_groups"]}
            references=complete["public_references"]
            for n in index["natives_without_observations"]:
                assert str(n) not in index["observations"]
                index["observations"][str(n)]={"windows":[]}
            first={int(n):min((w["day_start"] for w in p["windows"]),default=None)
                   for n,p in index["observations"].items()}
        assert set(scope["native_ids"])<=set(first) and not set(scope["native_ids"])&runner.OVERLAY_IDS
        sample=select_year(plan,recipe,index,transitions,choose,scope_keys)
        samples.append(sample)
        early=sample["early_no_history_cases"]
        assert len(early)==upstream[year]["cached_no_observation_by_endpoint_months"]
        for q in early:
            assert sum(1 for k in sample["sample"] if k[:2]==[q["period_id"],q["native"]])==61
        plan_ref=save(f"bucket00_{year}_plan.json",plan)
        run=A92/f"run_bucket00_{year}_a94"
        assert not run.exists()
        release=dict(template["release_template"],year=year,batch_plan=plan_ref,expected_keys=scope["keys"],
            batch_key_sha256=scope["canonical_keys_sha256"],run_path=str(run),
            real_factor_execution_released=False,independent_expectations_sha256=None)
        argv=list(template["argv_after_actual_release"])
        for key,value in (("--year",year),("--batch-plan",plan_ref["path"]),("--run-dir",run)):
            argv[argv.index(key)+1]=str(value)
        planned.append(dict(bucket=0,year=year,expected_keys=scope["keys"],key_sha256=scope["canonical_keys_sha256"],
            security_months=scope["eligible_security_months"],native_count=len(scope["native_ids"]),
            phase_keys={p:s["keys"] for p,s in plan["phase_keys"].items()},
            microbatches=sum(len(p["microbatches"]) for p in plan["phase_keys"].values()),
            exact_plan=plan_ref,prepared_file_paths=sorted(map(str,allowed)),
            base_encoded_plus_decoded_upper_bytes=upstream[year]["base_encoded_plus_decoded_upper_bytes"],
            phase_budget=upstream[year]["phases"],overlay_keys=0,missing_overlay_is_data_blocker=False,
            early_no_history=early,early_no_history_keys=61*len(early),expected_no_history_state="SOURCE_NULL",
            independent_sample_keys=sample["sample_keys"],independent_sample_key_sha256=sample["sample_keys_sha256"],
            argv_after_actual_release=argv,release_template=release))
    assert set(groups)=={r["path"] for r in inputs["prepared_cache_parts"]}
    parts,caps,num_frames,num_rows=union_frames(samples,index,groups)
    quoted=sum(x["pin"]["bytes"] for x in parts)
    refs=sum(r["bytes"] for r in references.values())
    assert quoted<=54817381 and refs==301548
    n=sum(b["expected_keys"] for b in planned)
    total_samples=sum(y["sample_keys"] for y in samples)
    assert n+88328==sum(summaries[0,y]["output_rows"] for y in range(2010,2026))
    assert sum(b["early_no_history_keys"] for b in planned)==61
    sampled=save("prespecified_scope.json",dict(status="METADATA_ONLY_FROZEN_CANDIDATE",bucket=0,
        method="B74 pressure ordering using B71 choose/scope_keys. Reset distinct stress IDs at each year boundary "
               "to keep the thirteen annual samples comparable. Force inclusion of every endpoint before first "
               "observation, with an extra seat only when unrepresented. Never select on values or outcomes.",
        selection_support=sample_source,source_ids=recipe["source_ids"],production_keys=n,
        independent_sample_keys=total_samples,years={str(y["year"]):y for y in samples},
        selected_native_caps=caps,exact_union_prepared_parts=parts,exact_union_frame_count=num_frames,
        exact_union_arrow_rows_before_clipping=num_rows,prepared_cache_encoded_upper_bytes=quoted,
        reference_pins=references,reference_bytes=refs,quote_plus_reference_upper_bytes=quoted+refs,
        oracle_limits_proposed=dict(quote_plus_reference_encoded_bytes=64*2**20,arrow_per_step_bytes=256*2**20,
            rss_bytes=2**30,threads=2,output_bytes=64*2**20,disk_reserve_bytes=8*2**30),
        later_comparison=dict(absolute_tolerance=1e-12,relative_tolerance=1e-10,
            checks=["full planned keys", "sample value and state", "raw kind and unit", "source and project version",
                    "point-in-time modeled clocks", "original and cache coordinates", "ordered physical dependency leaves"]),
        may_open_subsequently="Only on a controller release. Read each selected prepared file once. Verify all 37 "
              "fields and frame SHA before clipping. Union native caps and preserve the original per-target cutoff.",
        real_numeric_body_reads=0,factor_calls=0))
    prior=doc(A93/"production_result.json","6337fd328540420d7ce38046a79001ee5dbe91d2659d9771c5381f4151612469")
    measured=[Fraction(b["output_pinned_bytes"],b["actual_keys"]) for b in prior["batches"]]
    weights=Fraction(sum(b["output_pinned_bytes"] for b in prior["batches"]),88328)
    bounds=lambda x:-(-x.numerator//x.denominator)
    estimates=[bounds(n*rate) for rate in (min(measured),weights,max(measured))]
    free=shutil.disk_usage(HERE).free
    cap=dict(max_formula_workers=2,rss_bytes_per_worker=runner.RSS_CAP,threads_per_worker=2,
        prepared_encoded_plus_arrow_bytes_per_worker=runner.CAP["encoded_plus_arrow"],
        output_bytes_cap_per_batch=runner.OWNED_OUTPUT_CAP,total_output_cap_bytes=13*runner.OWNED_OUTPUT_CAP,
        observed_free_bytes=free,minimum_disk_reserve_bytes=8*2**30,
        remaining_expected_output_bytes_low_weighted_high=estimates,
        aggregate_prepared_encoded_plus_arrow_before_rowgroup_projection_upper_bytes=
            sum(b["base_encoded_plus_decoded_upper_bytes"] for b in planned),same_frozen_cache_across_years=True)
    assert free>=cap["total_output_cap_bytes"]+cap["minimum_disk_reserve_bytes"]
    profile=save("runtime_profile.json",timings(prior))
    save("bucket00_remaining_13.json",dict(status="PLANNED_NO_REAL_EXECUTION_RELEASE",bucket=0,
        years=planned,remaining_keys=n,bucket_all_16_years_keys=n+88328,previous_produced_keys=88328,
        source_unit_contract=role_ref,independent_oracle_readset=sampled,runtime_profile=profile,resources=cap,
        invariant="Bucket 00 is base-only; no unsupported overlay keys in these years. Preserve all eligible keys. "
                  "Continue unaffected years when an isolated runtime exception or justified HELD occurs; genuine "
                  "source, calendar, unit or commit errors remain visible and retain their committed prefixes.",
        cache_manifest=inputs["manifest"],existing_input_acceptance=inputs["input_qa"],
        metadata_control_bytes_read_direct=sum(p["bytes"] for _,p in READS.values()),
        runner_metadata_control_bytes=rx.count["control"],
        zero_cache_payload_reads=True,zero_actual_math_or_effect_runs=True))
    print(json.dumps(dict(remaining_keys=n,years=len(planned),sample_keys=total_samples,oracle_frames=num_frames,
                          oracle_rows=num_rows,oracle_read_bytes=quoted+refs,
                          earliest=next(b["early_no_history"] for b in planned if b["early_no_history"]),
                          output_estimates=estimates),ensure_ascii=False))


if __name__=="__main__":
    main()
