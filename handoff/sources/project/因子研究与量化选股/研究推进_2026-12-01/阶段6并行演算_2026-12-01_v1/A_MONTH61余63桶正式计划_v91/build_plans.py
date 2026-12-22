"""Build MONTH61 plans from pinned metadata only; no Parquet or formula calls."""

import argparse
from collections import Counter
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
import resource
import shutil
import sys


HERE = Path(__file__).resolve().parent
NUM = HERE.parent
PROJECT = NUM.parents[2]
CTL = PROJECT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
A84 = NUM / "A_MONTH61预检与全价量缓存接入_v84"
A86 = NUM / "A_MONTH61输入状态守卫与批次调度_v86"
D74 = NUM / "D_其余63桶价量共享缓存准备_v74"
B74 = NUM / "B_A84与D74独立人工审查_v74"
RICH_CONTRACT = "D74_SHARED_BASE_QUOTE_INPUT_V1"
CLEAN = "D74_BUCKET_PREPARED_WAIT_INDEPENDENT_INPUT_QA"
OVERLAY_IDS = {641563, 641950}
CACHE_LIMIT = 268435456
OUTPUT_LIMIT = 67108864
READS = Counter()


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def pin(path, data):
    return {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def read(path, binding, role, decode=True):
    path = Path(path)
    raw = path.read_bytes()
    actual = pin(path, raw)
    if isinstance(binding, str):
        need(actual["sha256"] == binding, f"Unexpected SHA for {path}")
    else:
        need(actual == binding, f"Unexpected identity for {path}")
    READS[role + "_bytes"] += len(raw)
    READS[role + "_files"] += 1
    return (json.loads(raw) if decode else raw), actual


def linked(binding, role):
    return read(binding["path"], binding, role)[0]


def save(path, document):
    with path.open("xb") as target:
        target.write(json.dumps(document, ensure_ascii=False, separators=(",", ":"),
                                sort_keys=True, allow_nan=False).encode() + b"\n")


def load_axis():
    manifest, _ = read(A86 / "delivery_manifest.json",
                       "469ea5069489663713a67bcd18813315d0b3cf9c57c892b9e30ef5f97430de69", "control")
    members = {Path(entry["path"]).name: entry for entry in manifest["files"]
               if Path(entry["path"]).parent == A86}
    axis_binding = members["batch_axis.py"]
    code, _ = read(axis_binding["path"], axis_binding, "code", decode=False)
    spec = importlib.util.spec_from_file_location("a91_frozen_axis", axis_binding["path"])
    module = importlib.util.module_from_spec(spec)
    exec(compile(code, axis_binding["path"], "exec"), module.__dict__)
    return module, members


def authoritative_inputs():
    receipt00, pin00 = read(CTL / "D75共享缓存结构质量与时钟中控独验_v1.json",
                            "29780056d31f9369edefab6b9d8da53e308f5d32aeb0533861b7a664c363623b", "control")
    handoff, handoff_pin = read(NUM / "D_桶00全价量缓存实际准备_v75/consumer_handoff.json",
                               "588c5336bb2d93ff3d0f03eed5f2ada3d770494181b061645632239d9f023354", "control")
    schema = linked(handoff["contract"], "control")["storage"]["exact_schema"]
    _, pin35_44 = read(CTL / "D77两桶缓存C89独验中控限定验收_v1.json",
                       "84de4c956357792b2af4e11ca576d740083eb22370b0feea9234268fa6360346", "control")
    readback, readback_pin = read(NUM / "D_桶35与44共享价量实际准备_v77/readback.json",
                                 "3b1ff967fcddab256e6391d6e839866dfc8ceee1eef1bd3eee4ae5a9f8b6d9bc", "control")
    receipt60, pin60 = read(CTL / "D78余60桶原生范围与元数据中控独立验收_v1.json",
                            "92e2e9918e29abf6c4ed604960785e941c21d2adcd78dedd365e80e14d7cef4d", "control")
    need(len(schema) == 37 and receipt00["rows"] == 704361 and not receipt60["root_cache_body_reads"],
         "Unexpected D74 contract or review status")
    entries = {0: (handoff["cache_manifest"], pin00, "STRUCTURE_QUALITY_MODEL_CLOCK_ONLY",
                   receipt00["rows"])}
    entries.update({row["bucket"]: (row["source_cache_manifest"], pin35_44,
                                    "INDEPENDENT_FRAME_HASH_SCHEMA_AND_MODEL_CLOCK",
                                    row["prepared_rows"]) for row in readback["buckets"]})
    entries.update({row["bucket"]: (row["cache_manifest"], pin60, "SOURCE_AND_CACHE_METADATA_ONLY",
                                    row["rows"]) for row in receipt60["per_bucket"]})
    need(set(entries) == set(range(64)) - {8}, "Exact remaining D74 manifests")
    return entries, schema, [handoff_pin, handoff["contract"], readback_pin, pin00, pin35_44, pin60]


def bucket_metadata(bucket, definition):
    binding, receipt, qa_scope, expected_rows = definition
    root = D74 / f"bucket_{bucket:02d}_input_v1"
    need(Path(binding["path"]) == root / "INPUT_DATA_MANIFEST.json", "Exact owned D74 root")
    manifest = linked(binding, "control")
    complete = linked(manifest["input_complete"], "control")
    index_binding, = [i for i in complete["controls"] if Path(i["path"]).name == "native_index.json"]
    need(Path(index_binding["path"]) == root / "native_index.json", "Exact native index path")
    index = linked(index_binding, "native_index_metadata")
    absent = set(complete["natives_without_observations"])
    need(manifest["status"] == complete["status"] == CLEAN and
         index["blocking_input_issues"] is False and
         all(type(index[key]) is int and index[key] == 0
             for key in ("base_clock_inconsistency_rows", "duplicate_native_date_rows")) and
         manifest["run_id"] == complete["run_id"] == index["run_id"] and
         manifest["bucket"] == complete["bucket"] == bucket and
         manifest["contract"] == RICH_CONTRACT and
         manifest["schema"] == "A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1" and
         manifest["source_body_read_once"] is True and manifest["no_fallback_to_source"] is True and
         manifest["prepared_observation_rows"] == complete["observations"] == expected_rows and
         not complete["native_coverage_unresolved"] and not index["native_coverage_unresolved"] and
         absent == set(index["natives_without_observations"]) and
         index["accepted_range"] == ["1997-12-31", "2025-12-31"] and
         all(key.startswith("1:") for key in index["source_carriers"]),
         f"D74 metadata invariants for bucket {bucket:02d}")
    groups = {row["facts"]["path"]: row["facts"] for row in complete["source_groups"]}
    need(len(groups) == len(complete["source_groups"]), "Duplicate prepared paths")
    for path, entry in groups.items():
        file = Path(path)
        need(file.parent == root / "parts" and file.suffix == ".parquet" and
             file.stat().st_size == entry["bytes"], f"Prepared path or size drift: {file}")
    observations = {int(native): row["windows"] for native, row in index["observations"].items()}
    owners = set()
    row_count = 0
    for native, windows in observations.items():
        need(native % 64 == bucket and native not in absent and bool(windows), "Invalid native index owner")
        for window in windows:
            key = (window["path"], window["cache_row_group"])
            need(key not in owners and window["part_sha256"] == groups[window["path"]]["sha256"] and
                 window["day_start"] <= window["day_end"] and window["rows"] > 0, "Inconsistent frame pin")
            owners.add(key)
            row_count += window["rows"]
    need(row_count == expected_rows, f"Unexpected frame row count for {bucket:02d}")
    record = dict(manifest=binding, input_complete=manifest["input_complete"], native_index=index_binding,
                  run_id=manifest["run_id"], input_qa=receipt, input_qa_scope=qa_scope,
                  prepared_rows=expected_rows, frames=len(owners), observed_natives=len(observations),
                  explicit_absences=len(absent), full_cache_encoded_bytes=sum(p["bytes"] for p in groups.values()),
                  full_cache_normalized_arrow_bytes=complete["counts"]["normalized_arrow_bytes"],
                  source_original_archive_carrier_namespace=1,
                  public_reference_pins=complete["public_references"],
                  prepared_cache_parts=list(groups.values()))
    return record, observations, absent, groups


def arrow_fixed_width(schema):
    widths = {"bool": 0, "string": 4, "int64": 8, "int32": 4, "uint8": 1, "uint16": 2,
              "date32[day]": 4, "timestamp[ns, tz=UTC]": 8, "double": 8}
    return sum(widths[f["type"]] for f in schema)


def scheduled_membership(axis, loaded, bucket):
    _, _, natives, flags, _, _ = loaded
    mask = natives % 64 == bucket
    return {month: natives[mask & (flags["eligible"][i] == 1)].tolist()
            for i, month in enumerate(axis.MONTHS)}


def batch_record(summary, membership, clock, observations, absent, groups, prepared, schema):
    all_ids = {n for ids in membership.values() for n in ids}
    need(all_ids <= (observations.keys() | absent | OVERLAY_IDS), "Unknown eligible native in D74 index")
    overlay = [(month, n) for month, ids in membership.items() for n in ids if n in OVERLAY_IDS]
    first = {n: min((w["day_start"] for w in observations.get(n, [])), default=None)
             for n in all_ids - OVERLAY_IDS}
    empty = [(month, n) for month, ids in membership.items() for n in ids if n not in OVERLAY_IDS and
             (first[n] is None or first[n] > clock[month]["observation_endpoint"])]
    caps = {n: clock[m]["observation_endpoint"] for m, ids in sorted(membership.items()) for n in ids}
    fixed = arrow_fixed_width(schema)
    residual = prepared["full_cache_normalized_arrow_bytes"] - prepared["prepared_rows"] * fixed
    need(residual >= 0, "Unexpected rich schema fixed width")
    phases = {}
    months = sorted(membership)
    for label, periods in (("H1", months[:6]), ("H2", months[6:])):
        active = {n for m in periods for n in membership[m]} - OVERLAY_IDS
        windows = [w for n in active for w in observations.get(n, []) if w["day_start"] <= caps[n]]
        files = {w["path"] for w in windows}
        rows = sum(w["rows"] for w in windows)
        phases[label] = dict(keys=sum(len(membership[m]) for m in periods) * 61,
                             base_prepared_file_count=len(files), base_prepared_frame_count=len(windows),
                             preclip_rows=rows, encoded_upper_bytes=sum(groups[p]["bytes"] + 16 for p in files),
                             decoded_upper_bytes=rows * (fixed + len(schema)) + (residual if rows else 0))
    total = sum(t["encoded_upper_bytes"] + t["decoded_upper_bytes"] for t in phases.values())
    need(len(all_ids) == summary["unique_native_this_year"] and
         sum(p["keys"] for p in phases.values()) == summary["output_rows"] ==
         sum(len(ids) for ids in membership.values()) * 61 and
         all(len(ids) == summary["months"][m]["eligible"] for m, ids in membership.items()) and
         len(overlay) == summary["qualification_classes"]["overlay_eligible"],
         "C79 membership and count mismatch")
    checks = []
    if overlay:
        checks.append("DUAL_NAMESPACE_OVERLAY_ADAPTER_AND_INPUT")
    if empty:
        checks.append("A89_NO_HISTORY_UNIT_FIX_ON_RICH_RUNNER")
    if total > CACHE_LIMIT:
        checks.append("TIGHTER_OWNED_CACHE_IO_BOUND_OR_BATCH_RESOURCE_REVIEW")
    if prepared["input_qa_scope"] == "SOURCE_AND_CACHE_METADATA_ONLY":
        checks.append("CACHE_CONTENT_QA_SCOPE_METADATA_ONLY")
    return dict(bucket=summary["bucket"], year=int(summary["year"]), expected_keys=summary["output_rows"],
                expected_key_sha256=summary["canonical_key_sha256"], unique_native=len(all_ids),
                eligible_security_months=summary["eligible_security_months"], phases=phases,
                base_encoded_plus_decoded_upper_bytes=total,
                cached_no_observation_by_endpoint_months=len(empty),
                cached_no_observation_by_endpoint_keys=len(empty)*61,
                overlay_security_months=len(overlay), overlay_keys=len(overlay)*61,
                overlay_native_ids=sorted({n for _, n in overlay}), preflight_notes=checks)


def first_scope(axis, loaded, record, prepared, members):
    prior, prior_pin = read(A84 / "bucket00_candidates.json",
                            "c76c108d7f1f1d7afeedde9822f9d8022e9c555efca74866f23c4e5a03139400", "control")
    official = next(x for x in prior["candidates"] if x["year"] == 2010)
    plan_binding = official["release_fields"]["batch_plan"]
    plan = linked(plan_binding, "control")
    need(plan == axis.formal_plan(0, 2010, loaded) and
         record["expected_keys"] == 34038 and not record["preflight_notes"], "First scope must match C79")
    bound = official["conservative_storage_reads"]
    need(bound["combined_prepared_encoded_arrow_upper_bytes"] ==
         record["base_encoded_plus_decoded_upper_bytes"] == 203980108, "First production I/O bound drift")
    independent, independent_pin = read(B74 / "bucket00_2010_exact_next_scope.json",
        "44e94a5f2c5cef97cb1c6715d4fdd0a70e767523eb06437eb91b270a2831cd20", "control")
    need(independent["prepared_manifest"] == prepared["manifest"] and
         independent["rollup"]["full_keys"] == 34038 and independent["rollup"]["sample_keys"] == 1464,
         "Independent selection scope mismatch")
    launcher = members["thinrunner.py"]
    read(launcher["path"], launcher, "code", decode=False)
    run = str(A86 / "run_bucket00_2010_a91")
    release = dict(official["release_fields"], launcher_sha256=launcher["sha256"], run_path=run,
                   independent_expectations_sha256=None, real_factor_execution_released=False)
    argv = [sys.executable, "-B", "-u", launcher["path"], "--real", "--phase", "baseline", "--bucket", "0",
            "--year", "2010", "--batch-plan", plan_binding["path"], "--prepared-manifest",
            prepared["manifest"]["path"], "--run-dir", run, "--release", "<controller-scoped-release-path>"]
    return dict(status="PLAN_ONLY_EXPECTATIONS_AND_REAL_RELEASE_NOT_PRESENT", batch=record,
                previous_verified_scope_metadata=prior_pin, batch_plan=plan_binding, inputs=prepared,
                launcher=launcher, planned_run_path=run, argv_after_actual_release=argv,
                environment_after_actual_release=dict(A73_FIRST_YEAR_RELEASE_SHA256="<actual release file SHA256>",
                    OPENBLAS_NUM_THREADS="2", OMP_NUM_THREADS="2", POLARS_MAX_THREADS="2"),
                release_template=release, production_storage_readset=bound,
                exact_pre_outcome_sample_readset=independent_pin, exact_sample_plan=independent["sample_plan"],
                sample_rollup=independent["rollup"], independent_QA_read_limits=independent["limits_requested"],
                independent_sample_encoded_read_upper_bytes=independent["encoded_D75_files_once_bytes"] +
                    independent["public_reference_bytes"],
                acceptance="Freeze independent expectations before output access. Compare sample raw values/types, "
                           "states/reasons, units, clocks and physical leaves. Check all 34,038 structural keys, "
                           "commits and codec lineage independently.", actual_formula_calls=0)


def capacity():
    first, first_pin = read(NUM / "A_首桶全年真实核算_v79/production_result.json",
                           "f305db3353b4db5de699e5d768246b9155658972d3216a53d1558d40a5240cc5", "control")
    later, later_pin = read(NUM / "A_MONTH61跨期真实重启_v83/production_result.json",
                           "34f598cee71cbe9e16370a0da54032be0f4aeb2a1d1b79be2085ae799b6c3ad3", "control")
    samples = [dict(year=2010, keys=first["committed_keys"], bytes=first["linked_bytes"])]
    samples += [dict(year=b["year"], keys=b["actual_keys"], bytes=b["output_pinned_bytes"]) for b in later["batches"]]
    ratios = [sample["bytes"] / sample["keys"] for sample in samples]
    keys = 29312757
    disk = shutil.disk_usage(HERE)
    return dict(samples=samples, receipts=[first_pin, later_pin], measured_original_bucket=8,
                remaining_bytes_low=int(keys*min(ratios)), remaining_bytes_high=int(keys*max(ratios)),
                remaining_bytes_at_2x_high=int(2*keys*max(ratios)),
                extrapolation_only=True, free_bytes_at_plan=disk.free, disk_reserve_bytes=8589934592,
                output_limit_per_job_bytes=OUTPUT_LIMIT, all_job_hard_caps_bytes=1008*OUTPUT_LIMIT,
                max_parallel_processes=2, rss_limit_per_process_bytes=2147483648, threads_per_process=2,
                prepared_encoded_plus_arrow_per_job_limit=CACHE_LIMIT, public_reference_bytes=301548,
                microbatch_key_cap=2048, per_native_session_cap=7400)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--materialize", nargs=2, metavar=("BUCKET", "YEAR"), type=int)
    parser.add_argument("--out", type=Path, default=HERE)
    args = parser.parse_args()
    axis, members = load_axis()
    loaded = axis.authority()
    recipe, summaries, _, _, _, _ = loaded
    if args.materialize:
        bucket, year = args.materialize
        need(bucket in set(range(64)) - {8} and 2010 <= year <= 2025, "Outside remaining bucket-year scope")
        path = args.out / f"bucket{bucket:02d}_{year}_plan.json"
        save(path, axis.formal_plan(bucket, year, loaded))
        print(path)
        return
    definitions, schema, pins = authoritative_inputs()
    buckets = {}
    jobs = []
    for bucket, definition in sorted(definitions.items()):
        prepared, observations, absent, groups = bucket_metadata(bucket, definition)
        buckets[bucket] = prepared
        all_members = scheduled_membership(axis, loaded, bucket)
        for year in range(2010, 2026):
            membership = {m: ids for m, ids in all_members.items() if int(m[:4]) == year}
            jobs.append(batch_record(summaries[bucket, year], membership, recipe["clocks"],
                                     observations, absent, groups, prepared, schema))
    aggregate = dict(bucket_years=len(jobs), keys=sum(j["expected_keys"] for j in jobs),
                     eligible_security_months=sum(j["eligible_security_months"] for j in jobs),
                     by_preflight_note=dict(Counter(note for j in jobs for note in j["preflight_notes"])),
                     overlay_keys=sum(j["overlay_keys"] for j in jobs),
                     base_empty_history_keys=sum(j["cached_no_observation_by_endpoint_keys"] for j in jobs))
    need((aggregate["bucket_years"], aggregate["keys"], aggregate["overlay_keys"]) ==
         (1008, 29312757, 2318), "Remainder axis total mismatch")
    first = first_scope(axis, loaded, jobs[0], buckets[0], members)
    resources = capacity()
    save(args.out / "bucket_inputs.json", dict(contract=RICH_CONTRACT, source_evidence=pins,
         exact_storage_schema=schema, inputs_by_bucket=buckets))
    save(args.out / "bucket_year_catalog.json", dict(status="METADATA_PLAN_ONLY", years=list(axis.YEARS),
         excluded_already_produced_bucket=8, full_formal_denominator=recipe["global_denominator"],
         full_phase6_source_denominator=527, other_phase6_sources=466, source_ids=recipe["source_ids"],
         canonical_axis_pins=dict(c79_manifest=axis.C79_SHA, a66_manifest=axis.A66_SHA),
         profile="MONTH61_C79_FORMAL_BUCKET_YEAR_NEXT_CLOSE_PLUS_ONE_V1",
         reference_scope="Complete source-specific historical dependencies. Output eligibility is not a reference filter.",
         resource_estimates=resources, remaining=aggregate, jobs=jobs))
    save(args.out / "bucket00_2010_next_scope.json", first)
    execution = dict(status="METADATA_PLAN_COMPLETE", pid=__import__("os").getpid(), explicit_reads=READS,
                     accounting_scope="read() calls only; A86.authority internal frozen metadata reads excluded",
                     prepared_payload_opens=0, original_market_body_opens=0, result_value_opens=0,
                     factor_calls=0, effect_calls=0, peak_rss_bytes_macos=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                     remaining=aggregate)
    save(args.out / "plan_check.json", execution)
    print(json.dumps(execution, ensure_ascii=False))


if __name__ == "__main__":
    main()
