"""Supplemental MONTH61 evidence from authorized D74 windows and frozen B formulas."""
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from types import ModuleType
import hashlib
import json
import math
import os
import shutil
import sys
import time
import traceback

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import audit as guard
from check_mixed import inventory as candidate_inventory

guard.HERE = HERE
guard.ALLOW_BODY.clear()
CURRENT = guard.SID
BUCKET, YEAR = guard.BUCKET, guard.YEAR
PARTS = guard.TAGS
KEY_COUNTS = dict.fromkeys(PARTS, 1830)
COMPUTES = ("compute-001", "compute-002")
FILE_COUNT, GROUP_COUNT = 12, 120
BUDGET = 64 << 20
TOLERANCE = {"abs": 1e-12, "rel": 1e-10}
need, checked, record = guard.need, guard.checked, guard.record


def wire(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def module(name, path, raw):
    loaded = ModuleType(name)
    loaded.__file__ = str(path)
    exec(compile(raw, str(path), "exec"), vars(loaded))
    return loaded


class PinnedControls:
    """Check frozen references while collecting exact metadata and formula pins."""
    def __init__(self):
        self.pins = {}

    def get(self, path, ref, lane="control"):
        path = Path(path)
        need(path == path.resolve() and path.suffix in (".py", ".json") and lane == "control",
             "FROZEN_CODE_OR_CONTROL_ONLY")
        raw = guard.read(path)
        pin = guard.raw_pin(path, raw)
        need(pin["sha256"] == (ref if isinstance(ref, str) else ref["sha256"])
             and (isinstance(ref, str) or pin["bytes"] == ref["bytes"])
             and (isinstance(ref, str) or ref.get("path", str(path)) == str(path)), "PIN_DRIFT:" + str(path))
        self.pins[str(path)] = pin
        return raw

    def json(self, path, ref):
        return json.loads(self.get(path, ref))


def bind():
    pinned = guard.doc(HERE / "bindings.json")
    guard.read(pinned["handoff"]["path"], pinned["handoff"])
    inputs = {key: checked(ref) for key, ref in pinned.items() if key != "handoff"}
    pre, result = inputs["preflight"], inputs["recovery_result"]
    case, refs = pre["case"], pre["provenance"]
    need(pre["scope"] == result["scope"] == CURRENT
         and result["preflight"] == pinned["preflight"]
         and pre["status"] == "FROZEN_READSET_COVERS_EXACT_MISSING_BLOCKS"
         and result["status"] == "MONTH61_54_2019_PRIVATE_RECOVERY_REPLAY_AND_FROZEN_B_CHECK_PASSED"
         and pre["missing_parts"] == KEY_COUNTS and pre["full_keys"] == guard.FULL_KEYS
         and pre["retained_keys"] == guard.OLD_KEYS and result["new_keys"] == guard.NEW_KEYS
         and not set(PARTS) & set(case["parts"])
         and pre["formal_credit_delta"] == result["formal_credit_delta"] == 0,
         "RECOVERY_AND_PREFLIGHT_SCOPE")
    old_node = checked(case["old_node"])
    policy = checked(old_node["execution_scope"])
    chosen = policy["annual"][CURRENT]
    need(refs["logical_node"] == case["old_node"] and refs["adoption"] == old_node["execution_scope"]
         and chosen == {"expected_ready": refs["original_B_ready"],
                        "input_acceptance": refs["original_B_input_acceptance"],
                        "oracle_scope": refs["original_B_release"]}
         and policy["code"] == refs["a92_code_and_b_oracle"], "ORIGINAL_TASK_AUTHORIZATION_JOIN")
    inventory = checked(policy["inventory"])
    inv, = (r for r in inventory["rows"] if (r["bucket"], r["year"]) == (BUCKET, YEAR))
    schedule = checked(inventory["a97_schedule"])
    schedule_bucket, = (r for r in schedule["buckets"] if r["bucket"] == BUCKET)
    job, = (r for r in schedule_bucket["year_jobs"] if r["year"] == YEAR)
    need(inv["source_readset"] == refs["a97_readset"] and inventory["a97_schedule"] == refs["a97_schedule"]
         and inv["overlay_keys"] == job["overlay_keys"] == 0, "FROZEN_SCHEDULE_SCOPE")
    plan = checked(case["plan"])
    exact = plan["exact_scope"]
    authority = checked(refs["a97_readset"])
    metadata = checked(authority["input_acceptance"])
    prepared = checked(authority["base_input_manifest"])
    complete = checked(prepared["input_complete"])
    index = checked(case["prep_index"])
    ready = checked(chosen["expected_ready"])
    release = checked(chosen["oracle_scope"])
    prior_scope = checked(ready["scope"])
    prior_input = checked(chosen["input_acceptance"])
    prior_oracle_ref, = (r for r in ready["files"] if r["path"].endswith("/expected_v1/oracle_receipt.json"))
    prior_oracle = checked(prior_oracle_ref)
    prior_readback = checked(ready["readback"])
    year, = (row for row in authority["years"] if row["year"] == YEAR)
    base = authority["base_readset"]
    files = base["parts"]
    need(authority["input_index"] == case["prep_index"] and authority["overlay"] is None
         and authority["base_input_manifest"] == refs["prepared_manifest"]
         and authority["input_acceptance"] == refs["original_input_metadata_acceptance"]
         and (exact["bucket"], exact["year"]) == (authority["bucket"], YEAR) == (BUCKET, YEAR)
         and authority["source_ids"] == exact["source_ids"] == prior_scope["sources"]
         and len(prior_scope["sources"]) == 61 and len(files) == FILE_COUNT
         and prepared["no_fallback_to_source"] is True and prepared["run_id"] == complete["run_id"] == index["run_id"]
         and complete["controls"].count(case["prep_index"]) == 1 and index["blocking_input_issues"] is False
         and metadata["status"] == "PASS_D78_ALL60_NATIVE_SCOPE_AND_LINKED_METADATA_ONLY"
         and any(row["bucket"] == BUCKET and row["cache_manifest"] == authority["base_input_manifest"]
                 for row in metadata["per_bucket"])
         and files == [group["facts"] for group in complete["source_groups"]]
         == release["prepared_parts"] == prior_scope["exact_prepared_parts"] == refs["prepared_part_pins"]
         and complete["public_references"] == base["public_reference_pins"] == release["public_reference_pins"]
         == prior_scope["public_reference_pins"] == refs["calendar_and_ff_reference_pins"],
         "FROZEN_D74_A97_B101_SOURCE_CHAIN")
    need(release["status"] == "OWNED_EXACT_B101_ORDINARY_BUCKET_CALCULATION_CHECK_ONLY"
         and release["adapter"] == policy["code"]["oracle"] and release["scope"] == ready["scope"]
         and release["bucket"] == BUCKET and release["phases"] == ["input", "expected", "readback"]
         and release["threads"] == 2
         and release["effects"] is release["original_source_opens"] is release["production_result_opens"] is False
         and ready["status"] == "EXPECTED_READY" and prior_input["status"] == "PASS_INPUT_ONLY"
         and prior_readback["status"] == "PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES"
         and all(x["release_sha256"] == chosen["oracle_scope"]["sha256"]
                 for x in (ready, prior_input, prior_oracle, prior_readback))
         and prior_oracle["fixed_tolerance"] == TOLERANCE
         and prior_scope["source_readset"] == refs["a97_readset"]
         and prior_input["D75_manifest_sha256"] == authority["base_input_manifest"]["sha256"],
         "FROZEN_B_SCOPE_AND_FORMULA_AUTHORITY")

    nodes = {f'H2_{n["sequence"]:02d}': n for n in plan["phase_keys"]["H2"]["microbatches"]}
    blocks = {part: nodes[part] for part in PARTS}
    owners = {n: part for part, node in blocks.items() for n in node["native_ids"]}
    need(len(owners) == 10 and all(len(node["native_ids"]) == 5 for node in blocks.values()),
         "EXACT_TEN_AUTHORIZED_SECURITIES")
    periods = plan["phase_keys"]["H2"]["periods"]
    need(periods == [f"{YEAR}{month:02d}" for month in range(7, 13)], "EXACT_JULY_DECEMBER_AXIS")
    keys = {part: sorted((p, n, sid, "raw") for p in periods for n in exact["membership"][p] if owners.get(n) == part
                         for sid in exact["source_ids"]) for part in PARTS}
    for part, part_keys in keys.items():
        need(len(part_keys) == KEY_COUNTS[part]
             and hashlib.sha256(wire(part_keys)).hexdigest() == blocks[part]["expected_canonical_key_sha256"],
             "FROZEN_SUPPLEMENTAL_KEY_SELECTION:" + part)

    baseline = prior_scope["years"][str(YEAR)]
    ready_year = ready["years"][str(YEAR)]
    prior_keys = set(map(tuple, baseline["sample"]))
    prior_sha = hashlib.sha256(wire(baseline["sample"])).hexdigest()
    sample_rebuilt = sorted((p, n, factor, "raw") for p, ids in year["sampled_native_ids_by_month"].items()
                            for n in ids for factor in authority["source_ids"])
    axis_summary = pre["frozen_B_summary"]
    need(len(prior_keys) == baseline["sample_keys"] == ready_year["sample_keys"] == year["sample_keys"]
         == inv["source_expectation_keys"] == axis_summary["sample_keys"] == guard.SAMPLES
         and prior_sha == baseline["sample_key_sha256"] == ready_year["sample_keys_sha256"]
         == year["sample_keys_sha256"] == inv["source_expectation_keys_sha256"] == axis_summary["sample_sha"]
         and prior_keys == set(sample_rebuilt)
         and exact["canonical_keys_sha256"] == ready_year["full_key_sha256"] == year["full_key_sha256"]
         == axis_summary["full_sha"] == job["expected_key_sha256"]
         and baseline["full_keys"] == axis_summary["full_keys"] == guard.FULL_KEYS
         and baseline["monthly_axis"] == year["reference_monthly_axes"]
         and not any(prior_keys & set(part_keys) for part_keys in keys.values()), "ORIGINAL_B_SET_DISJOINT")

    for name in ("candidate_mixed_B", "moderator_mixed_B"):
        mixed = inputs[name]
        whole = mixed["whole_year"]
        need(mixed["status"] == "PASS_PRIVATE_MIXED_SOURCE_FULL_B_COMPARISON_CANDIDATE_ONLY"
             and mixed["scope"] == CURRENT and mixed["original_plan"] == case["plan"]
             and mixed["expected_sample_axis"] == axis_summary and not mixed["official_B_receipt"]
             and mixed["formal_credit_delta"] == 0
             and mixed["sample_keys_in_new_parts"] == dict.fromkeys(PARTS, 0)
             and (whole["full_keys"], whole["numerical_keys"]) == (guard.FULL_KEYS, guard.SAMPLES)
             and not (whole["structural_differences"] or whole["independent_sample_differences"])
             and mixed["first_private_compute_exit"] == pinned["compute-001_exit"]
             and mixed["private_compute_exit"] == pinned["compute-002_exit"]
             and mixed["private_compute_output"] == pinned["compute-002_output"],
             "INDEPENDENT_MIXED_B_REFERENCE:" + name)
    need(result["comparison"] == pinned["candidate_mixed_B"]
         and guard.read(result["comparison_exit"]["path"], result["comparison_exit"]).strip() == b"0",
         "REAL_ORIGINAL_MIXED_COMPARISON_EXIT")

    caps = {n: max(exact["scheduled_clocks"][p]["observation_endpoint"] for p in exact["months"]
                   if n in exact["membership"][p]) for n in owners}
    need(dict.fromkeys(map(str, owners), "2019-12-31") == {str(n): cap for n, cap in caps.items()}
         == pre["approved_caps"] and pre["prepared_index_range"] == index["accepted_range"], "FROZEN_OBSERVATION_CAP")
    scheduled = {(files[v[1]]["path"], v[2]): v for v in base["production_union_frames"] if v[0] in owners}
    groups = defaultdict(list)
    windows = []
    for native, cap in sorted(caps.items()):
        need(cap <= base["production_native_caps"][str(native)]
             and native not in base["explicit_base_no_observations"], "NATIVE_OUTSIDE_ORIGINAL_CAP")
        for window in index["observations"][str(native)]["windows"]:
            first, last = window["day_start"], window["day_end"]
            if first > cap:
                continue
            path, rg, ordinal = window["path"], window["cache_row_group"], window["source_group"]
            planned = [native, ordinal, rg, window["rows"], first, last, window["hash"]]
            need(scheduled.get((path, rg)) == planned and files[ordinal]["path"] == path
                 and files[ordinal]["sha256"] == window["part_sha256"], "UNAUTHORIZED_WINDOW:" + str((path, rg)))
            groups[path].append((native, window))
            windows.append(dict(path=path, cache_rg=rg, native=native, sha256=window["hash"],
                part_sha256=window["part_sha256"], indexed_rows=window["rows"], first_date=first,
                last_date=last, cap=cap))
    group_keys = {(w["path"], w["cache_rg"]) for w in windows}
    need(windows == pre["approved_windows"] and len(group_keys) == len(windows) == GROUP_COUNT
         and set(groups) == {r["path"] for r in files}, "EXACT_120_WINDOWS_12_FILES")
    simple_windows = {(w["path"], w["cache_rg"]): {k: w[k] for k in ("path", "cache_rg", "native", "sha256")}
                      for w in windows}

    terminal_receipts, candidates = {}, {}
    for label in COMPUTES:
        launch, exit_note, output, resource = (inputs[f"{label}_{kind}"]
                                                 for kind in ("start", "exit", "output", "resource"))
        summary = result["actual_runs"][label]
        io = output["calculation_io"]
        events = {(v["path"], v["cache_rg"]): v for v in io["owned_native_events"]}
        root = HERE.parent / label / "new_output"
        need(launch["scope"] == output["scope"] == CURRENT
             and launch["original_plan"] == output["source_plan"] == case["plan"]
             and launch["original_scope"] == output["original_frozen_scope"] == case["scope_ref"]
             and launch["original_launcher"] == policy["code"]["launcher"]
             and launch["original_logical_id_reference"] == old_node["identity"]
             and launch["original_a92_calculation_id_reference"] == output["calculation_identity"]
             == pre["original_calculation_id"]
             and launch["missing"] == blocks and Path(launch["result_dir"]) == root
             and launch["candidate_dispatch"] == output["candidate_dispatch"]
             and output["input_manifest"] == authority["base_input_manifest"]
             and output["status"] == "PRIVATE_A92_TWO_BLOCKS_COMPUTED" and output["nonce"] == label
             and output["new_keys"] == guard.NEW_KEYS and output["formal_credit_delta"] == 0
             and {Path(r["path"]).parent.name for r in output["new_commits"]} == set(PARTS)
             and launch["pid"] == exit_note["pid"] == io["pid"] == summary["pid"]
             and (io["bucket"], io["year"], io["original_quote_opens"]) == (BUCKET, YEAR, 0)
             and exit_note["exit"] == summary["exit"] == 0 and exit_note["reason"] is None
             and summary["exit_receipt"] == pinned[f"{label}_exit"]
             and summary["resource"] == pinned[f"{label}_resource"]
             and summary["candidate_result"] == pinned[f"{label}_output"],
             "ACTUAL_CANDIDATE_EXIT_AND_CUSTODY_JOIN:" + label)
        launched_windows = {(w["path"], w["cache_rg"]): w for w in launch["authorized_native_groups"]}
        need(launched_windows == simple_windows and len(launch["authorized_native_groups"]) == GROUP_COUNT
             and launch["authorized_cache_parts"] == sorted(files, key=lambda p: p["path"])
             and len(events) == len(io["owned_native_events"]) == GROUP_COUNT and set(events) == group_keys
             and all((events[w["path"], w["cache_rg"]]["logical_hash"],
                      events[w["path"], w["cache_rg"]]["observed_rows"]) == (w["sha256"], w["indexed_rows"])
                     for w in windows), "BOTH_REAL_COMPUTE_READSETS:" + label)
        for ref in (launch["candidate_driver"], launch["candidate_dispatch"]):
            guard.read(ref["path"], ref)
        terminal_receipts[label] = dict(pid=exit_note["pid"], exit=exit_note["exit"],
            finished_local=exit_note["finished_local"], original_quote_opens=io["original_quote_opens"],
            peak_rss_bytes=summary["process_peak_rss"], start=pinned[f"{label}_start"],
            output=pinned[f"{label}_output"], exit_receipt=pinned[f"{label}_exit"])
        candidates[label] = dict(root=root, output=output, events=events)
    need(candidates["compute-001"]["events"] == candidates["compute-002"]["events"],
         "COMPUTE_OWNED_EVENTS_DIVERGED")
    return dict(pinned=pinned, case=case, exact=exact, year=year, blocks=blocks, keys=keys, owners=owners,
                caps=caps, groups=groups, files=files, index=index, complete=complete, periods=periods,
                prior_keys=baseline["sample"], prior_oracle=prior_oracle, prior_oracle_ref=prior_oracle_ref,
                b_input=prior_input, policy=policy, release=release, refs=refs, mixed=mixed, result=result,
                original_actual=candidates["compute-002"]["events"], axis_summary=axis_summary,
                candidates=candidates, terminal_receipts=terminal_receipts)


def read_frames(ctx, controls, b80, transport, cal, evidence):
    schema, logical_hash = b80.rich_contract(controls)
    carrier_locs, source_locs = set(), set()
    observations = {n: {} for n in ctx["owners"]}
    total = Counter()
    for ordinal, pin in enumerate(ctx["files"]):
        path = Path(pin["path"])
        current = transport.identity(path)
        need(path == path.resolve() and current[2] == pin["bytes"], "CACHE_PART_IDENTITY")
        with path.open("rb", buffering=0) as raw:
            filest = os.fstat(raw.fileno())
            need((filest.st_dev, filest.st_ino, filest.st_size, filest.st_mtime_ns) == current,
                 "CACHE_IDENTITY_ON_OPEN")
            reader = transport.RangeFile(raw, pin["bytes"], 32 << 20, ctx["release"]["budgets"]["encoded_prepared"])
            md, footer = transport.parquet_footer(reader)
            need(md.schema.to_arrow_schema().equals(schema, check_metadata=True)
                 and md.num_rows == ctx["complete"]["source_groups"][ordinal]["rows"], "FROZEN_D74_SCHEMA")
            with pq.ParquetFile(pa.PythonFile(reader, mode="r"), metadata=md, pre_buffer=False) as file:
                for native, window in sorted(ctx["groups"][str(path)], key=lambda x: x[1]["cache_row_group"]):
                    group = window["cache_row_group"]
                    chunks = [transport.chunk(md.row_group(group), col, j, footer)[:2]
                              for j, col in enumerate(schema.names)]
                    reader.enable_body(chunks)
                    old_bytes, events = reader.counts["body"], len(reader.events)
                    frame = file.read_row_group(group, use_threads=False)
                    reads = reader.events[events:]
                    encoded = reader.counts["body"] - old_bytes
                    need((frame.schema.equals(schema, check_metadata=True) and len(frame) == window["rows"]
                          and logical_hash(frame) == window["hash"] and encoded == sum(b-a for a, b in chunks)),
                         "AUTHORIZED_FULL_FRAME_HASH_OR_RANGE")
                    clipped = 0
                    days = frame["date"].to_pylist()
                    need(days == sorted(set(days)) and days[0].isoformat() == window["day_start"]
                         and days[-1].isoformat() == window["day_end"]
                         and set(frame["native_security_id"].to_pylist()) == {native}, "FROZEN_NATIVE_WINDOW_AXIS")
                    selected = frame.filter(pc.less_equal(frame["date"], datetime.fromisoformat(
                        ctx["caps"][native]).date()))
                    geometry = ctx["index"]["source_carriers"][f"1:{ordinal}"]
                    for row in selected.to_pylist():
                        day = row["date"].isoformat()
                        carrier = row["carrier_physical_ordinal"]
                        physical = row["source_row_id"]
                        need(row["source_namespace_id"] == 1 and row["carrier_row_group"] == ordinal
                             and carrier == geometry["start"] + row["carrier_row_offset"]
                             and geometry["start"] <= carrier < geometry["start"] + geometry["rows"]
                             and day not in observations[native] and carrier not in carrier_locs
                             and physical not in source_locs and row["assumed_available_at"] == cal[1][day]
                             and row["available_at"] is row["published_at"] is None, "D74_PINNED_SOURCE_COORDINATE_CLOCK")
                        observations[native][day] = dict(namespace=1, carrier=carrier,
                            clock=row["assumed_available_at"], mask=row["field_issue_mask"],
                            **{name: row[name] for name in ("high", "low", "close", "closeadj", "closeunadj", "volume")})
                        carrier_locs.add(carrier)
                        source_locs.add(physical)
                        clipped += 1
                    a = ctx["original_actual"][str(path), group]
                    need((encoded, len(frame), clipped) == (a["encoded_body_bytes"], a["observed_rows"], a["selected_rows"]),
                         "EXACT_PRIOR_APPROVED_RANGE_BOUND")
                    total.update(groups=1, body_bytes=encoded, decoded_arrow_bytes=frame.nbytes, rows=clipped)
                    need(total["decoded_arrow_bytes"] <= ctx["release"]["budgets"]["decoded_arrow"]
                         and total["body_bytes"] <= ctx["release"]["budgets"]["encoded_prepared"]
                         and guard.peak() < guard.CAP, "ORIGINAL_READ_LIMIT")
                    evidence["range_reads"].append(dict(path=str(path), native=native, row_group=group,
                        cap=ctx["caps"][native], rows_retained=clipped, rows_before_clip=len(frame),
                        approved_frame_sha256=window["hash"], encoded_body_bytes=encoded,
                        decoded_arrow_bytes=frame.nbytes, exact_reads=reads))
            need(transport.identity(path) == current, "CACHE_PART_MOVED_DURING_READ")
            # The last per-frame allowlist must reject an actual read from the footer.
            reader.seek(footer)
            denial = guard.switched_failure(lambda: reader.read(1), "OUTSIDE_COLUMN_CHUNKS")
            evidence["scope_negative_tests"].append({"file": str(path), "unapproved_footer_as_body": denial})
            total["footer_and_magic_bytes"] += reader.counts["footer"]
    need(total["groups"] == GROUP_COUNT and all(observations.values()), "EVERY_AUTHORIZED_GROUP_AND_NATIVE_PRESENT")
    return observations, total


class TraceDigest:
    """Keep the frozen B dependency calculation while recording only its stream identity."""
    def __init__(self):
        self.sha = hashlib.sha256()
        self.lines = 0

    def write(self, line):
        self.sha.update(line)
        self.lines += 1


def expectations(ctx, b71, formula, observations, cal, dates, archives):
    oracle, _, contracts, oracles, implementation = formula
    need(contracts == ctx["prior_oracle"]["source_contracts"], "ALL_61_FROZEN_CONTRACTS")
    trace_store = TraceDigest()
    trace = implementation["Trace"](trace_store)
    first_bad, month_plans = {}, {}
    scope_type = implementation["adapt_scope"](oracle, trace, first_bad, month_plans)
    expected = {}
    for native, seq in sorted(observations.items()):
        part = ctx["owners"][native]
        periods = sorted({k[0] for k in ctx["keys"][part] if k[1] == native})
        months = {oracle.month(ctx["exact"]["scheduled_clocks"][p]["observation_endpoint"]) for p in periods}
        fields = ("high", "low", "close", "volume")
        prefix = []
        for day, row in sorted(seq.items()):
            if not all(row[f] is not None and not row["mask"] & b71.MASKS[f] and math.isfinite(row[f])
                       and (row[f] >= 0 if f == "volume" else row[f] > 0) for f in fields):
                first_bad[native] = day
                break
            prefix.append(dict(session_date=day, **{f:row[f] for f in fields}))
        month_plans[native] = defaultdict(list)
        for row in oracles["independent_hl"](prefix):
            mo = oracle.month(row["date"])
            if mo in months:
                month_plans[native][mo].append(row)
        for period in periods:
            clock = ctx["exact"]["scheduled_clocks"][period]
            old_clock = ctx["year"]["reference_monthly_axes"][period]
            end = clock["observation_endpoint"]
            need(end == old_clock["observation_endpoint"] == cal[2][oracle.month(end)]
                 and cal[1][end].isoformat() == old_clock["baseline_B53_at"] == clock["observation_ready_at"]
                 and (cal[1][end] + timedelta(seconds=1)).isoformat() == old_clock["score_at"]
                 == clock["signal_available_at"], "FROZEN_AND_INDEPENDENT_CALENDAR_ENDPOINT")
            target = dict(period_id=period, observation_endpoint=end, score_at=old_clock["score_at"])
            bounded = {d: r for d, r in seq.items() if d <= end}
            evaluator = scope_type(native, cal, dates, bounded, archives, target, oracles, contracts)
            for source in sorted(contracts):
                row = evaluator.calculate(source)
                key = tuple(row["key"])
                need(key == (period, native, source, "raw") and key not in expected, "INDEPENDENT_CALCULATOR_KEY")
                expected[key] = row
        print(f"Frozen B formulas {part} native={native}: {len(periods)} monthly endpoints", flush=True)
    need(set(expected) == set(ctx["keys"][PARTS[0]] + ctx["keys"][PARTS[1]]), "COMPLETE_SUPPLEMENTAL_EXPECTED_KEYS")
    return expected, dict(sha256=trace_store.sha.hexdigest(), unique_nodes=trace_store.lines, leaves=trace.leaves)


VALUE_METADATA = ("source_version", "project_version", "unit_basis", "parameters", "raw_kind",
                  "signal_available_at", "latest_input_available_at", "observation_endpoint")
UNOBSERVED_DATES = ("actual_published_at", "actual_available_at", "actual_qualification_published_at",
                    "actual_published_available_at", "actual_historical_publication_at", "actual_historical_available_at")
METADATA_FIELDS = VALUE_METADATA + ("qualification_model_clock", "factor_input_origin", "origin") + UNOBSERVED_DATES


def compare_row(actual, expected, numeric_equal):
    checks = {name: actual.get(name) == expected[name] for name in ("state", *VALUE_METADATA)}
    # Match the frozen B numerical and state contract. Its final comparison
    # does not require the independent derivation's diagnostic text to match.
    checks["raw_value"] = numeric_equal(actual["raw_value"], expected["raw_value"])
    checks["qual_model_clock"] = actual.get("qualification_model_clock") == expected["qualification_model_at"]
    checks["origin"] = actual.get("factor_input_origin") == actual.get("origin") == expected["origin"]
    checks["unobserved_dates_null"] = all(actual.get(name) is None for name in UNOBSERVED_DATES)
    return [name for name, matches in checks.items() if not matches]


def read_candidate(ctx, kernel, expected, evidence):
    ranges = [[ctx["index"]["source_carriers"][f"1:{i}"][k] for k in ("start", "rows")]
              for i in range(len(ctx["files"]))]
    ready = ctx["refs"]["original_B_ready"]
    _, v = kernel.engine_for(dict(bucket=BUCKET, expected=ready, rows=ctx["b_input"]["prepared_sample_rows"],
               summary=ctx["axis_summary"], ranges=ranges, sample_total=ctx["prior_oracle"]["keys"],
               home=Path(ready["path"]).parent, year=YEAR))
    cross, axis, evidence["decoder_bootstrap_bytes"] = v.load_b72()
    control = axis.Control()
    geometry = cross.prepared_geometry(control)
    cmp, base, b66, core, codec, _ = cross.bootstrap(control)
    evidence["decoder_control_pins"] = control.events
    core_ref, = (r for r in control.events if r["path"] == core.__file__)
    evidence["frozen_comparison_core"] = core_ref
    budget = cmp.OutputReadBudget(v.CAPS["encoded"], v.CAPS["arrow"], guard.CAP, guard.peak)
    inventories = {}
    for label in COMPUTES:
        candidate = ctx["candidates"][label]
        root = candidate["root"]
        output = candidate["output"]
        claims = {Path(ref["path"]).parent.name: ref for ref in output["new_commits"]}
        commits, members, coordinates = candidate_inventory(root, claims, None)
        need(set(commits) == set(PARTS) and set(coordinates) == set(ctx["owners"])
             and len([p for p in members if p.suffix == ".parquet"]) == 24,
             "EXACT_24_PARQUETS_AND_TEN_COORDINATES:" + label)
        for part, commit in commits.items():
            final = ctx["result"]["new_parts"][part]
            need(commit["identity"] == output["calculation_identity"]
                 and commit["keys"] == final["keys"] == KEY_COUNTS[part]
                 and commit["plain_sha256"] == final["canonical_rows_sha256"]
                 and commit["key_sha256"] == final["key_sha256"]
                 and commit["states"] == final["states"], "BOUND_COMMIT_INVENTORY:" + label + ":" + part)
            if label == "compute-002":
                need(claims[part] == final["commit"], "PARENT_RESULT_CANDIDATE_PIN")
        inventories[label] = (root, claims, members)

    first_root, _, first_members = inventories["compute-001"]
    root, claims, members = inventories["compute-002"]
    decoder_pins = {p.relative_to(root): q for p, q in members.items() if p.suffix == ".parquet"}
    first_checked = []
    evidence["candidate_payload_read_started_local"] = datetime.now().astimezone().isoformat()
    for path, ref in first_members.items():
        if path.suffix != ".parquet":
            continue
        later = decoder_pins[path.relative_to(first_root)]
        need((ref["bytes"], ref["sha256"]) == (later["bytes"], later["sha256"]),
             "TWO_COMPUTE_PARQUET_HASH_DIVERGENCE:" + str(path))
        guard.read(path, ref)
        first_checked.append(ref)
    evidence["first_compute_parquets_checked_after_seal"] = first_checked
    evidence["second_compute_parquet_pins"] = list(decoder_pins.values())
    branch = cross.ScopedBranch(root, ctx["candidates"]["compute-002"]["output"]["calculation_identity"],
                               list(members.values()), list(claims.values()), budget, len(PARTS))
    builds = ctx["policy"]["code"]
    cmp.PROFILES["SUPPLEMENTAL"] = {
        "commit_schema_version": "A80_BUCKET_YEAR_MICROBATCH_CHECKPOINT_V1",
        "commit_verifier_sha256": builds["guard"]["sha256"],
        "checkpoint_launcher_sha256": builds["launcher"]["sha256"],
        "checkpoint_runtime_config_sha256": builds["runtime"]["sha256"],
    }
    decoder_counts = Counter()
    decoder = base.independent_codec(codec, decoder_counts)
    decoder.VERSION = codec.VERSION
    sidecars = {}
    comparisons = []
    negatives = {}
    for part in PARTS:
        node = ctx["blocks"][part]
        commit, rows = cmp.decode_bound(branch, "SUPPLEMENTAL", "H2", node, set(ctx["keys"][part]),
                                        b66, decoder, geometry, sidecars)
        need(commit["plain_sha256"] == ctx["mixed"]["custody_by_part"][part]["plain_sha256"], "MIXED_B_COMMIT_PIN")
        keyed = {b66.key(r): r for r in rows}
        need(len(rows) == len(keyed) == len(ctx["keys"][part])
             and set(keyed) == set(ctx["keys"][part]), "CANDIDATE_KEYS_EXACT")
        for key, r in sorted(keyed.items()):
            e = expected[key]
            core.check_expected(e)
            fields = compare_row(r, e, core.numeric_equal)
            actual, want = r["raw_value"], e["raw_value"]
            is_finite = type(want) is float and math.isfinite(want)
            limit = TOLERANCE["abs"] + TOLERANCE["rel"] * abs(want) if is_finite else None
            delta = actual - want if type(actual) is float and math.isfinite(actual) and is_finite else None
            comparisons.append(dict(part=part, key=key, expected_state=e["state"], actual_state=r["state"],
                expected_reason=e["reason"], actual_reason=r.get("reason"),
                reason_text_equal=e["reason"] == r.get("reason"), expected_raw=want, actual_raw=actual,
                actual_minus_expected=delta, abs_error=abs(delta) if delta is not None else None,
                tolerance=limit, exact_bits=(b66.bits(actual) == e["raw_float64_bits"] if delta is not None else None),
                expected_bits=e["raw_float64_bits"], actual_bits=b66.bits(actual) if delta is not None else None,
                actual_metadata={field: r.get(field) for field in METADATA_FIELDS},
                differences=fields, differing_actual_fields={f:r.get(f) for f in fields}))
            test_key = part, e["state"]
            if test_key not in negatives and not fields:
                if is_finite:
                    changed = {"raw_value": want + 100 * limit}
                elif e["state"] == "SOURCE_NULL":
                    changed = {"raw_value": 0.0}
                else:
                    changed = {"state": "SOURCE_NULL"}
                refused = compare_row(r | changed, e, core.numeric_equal)
                need(set(refused) == set(changed), "NEGATIVE_CONTROL_NOT_REJECTED")
                negatives[test_key] = dict(part=part, key=key, original_state=e["state"], mutation=changed,
                                           expected_rejection=list(changed), actual_rejection=refused)
            if is_finite and not fields:
                for field, changed in (("unit_basis", "invalid_unit"),
                                       ("signal_available_at", e["latest_input_available_at"])):
                    test_key = part, field
                    if test_key in negatives:
                        continue
                    if changed == r[field]:
                        changed = r["observation_endpoint"]
                    refused = compare_row(r | {field: changed}, e, core.numeric_equal)
                    need(refused == [field], "METADATA_NEGATIVE_CONTROL_NOT_REJECTED")
                    negatives[test_key] = dict(part=part, key=key, original_state=e["state"],
                                               mutation={field: changed}, expected_rejection=[field],
                                               actual_rejection=refused)
    branch.check_all_used()
    evidence.update(candidate_commit_and_payload_reads=budget.events, candidate_budget=dict(budget.counts),
                    decoder_counts=dict(decoder_counts), comparison_negative_tests=list(negatives.values()))
    return comparisons


def run(work, evidence):
    ctx = bind()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    need(shutil.disk_usage(work).free >= ctx["release"]["budgets"]["reserve"] + BUDGET, "ORIGINAL_DISK_RESERVE")
    controls = PinnedControls()
    adapter_ref = ctx["release"]["adapter"]
    adapter = module("_supp_original_B101_formula_binding", adapter_ref["path"],
                     controls.get(adapter_ref["path"], adapter_ref))
    _, _, b80, _, b71, bootstrap = adapter.bootstrap(work, BUCKET)
    need(bootstrap == ctx["b_input"]["code_bindings"] == ctx["prior_oracle"]["code_bindings"], "ORIGINAL_B_BOOTSTRAP")
    formula = b71.oracle_definitions(controls)
    _, parse, contracts, _, _ = formula
    refs = ctx["complete"]["public_references"]
    guard.ALLOW_BODY.update(Path(r["path"]) for r in refs.values())
    public = {name: guard.read(r["path"], r) for name, r in refs.items()}
    cal, dates = parse["parse_calendar"](next(v for n, v in public.items() if n.endswith(".gz")),
                                         *ctx["index"]["accepted_range"])
    archives = (parse["parse_ff"](next(v for n, v in public.items() if "_daily_" in n), "daily"),
                parse["parse_ff"](next(v for n, v in public.items() if n.endswith(".zip") and "_daily_" not in n),
                                 "monthly"))
    a66 = Path(adapter.NUM) / "A_正式月度61网格与列式原型_v66"
    manifest = controls.json(a66 / "delivery_manifest.json",
                             "ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28")
    ref, = (r for r in manifest["files"] if r["relative_path"] == "local_io.py")
    transport = module("_supp_original_range_transport", ref["path"], controls.get(ref["path"], ref))
    guard.ALLOW_BODY.update(Path(p) for p in ctx["groups"])
    record(work / "SELECTION.json", {
        "scope": CURRENT, "selection": "All H2_07 and H2_08 keys from the frozen July–December 2019 plan before any candidate payload is opened",
        "keys_by_part": ctx["keys"], "caps": ctx["caps"], "plan": ctx["case"]["plan"],
        "old_B_sample_count": len(ctx["prior_keys"]), "old_B_sample_overlap": 0,
        "original_B_axes": ctx["axis_summary"], "planned_clocks": {
            p: ctx["exact"]["scheduled_clocks"][p] for p in ctx["periods"]},
        "tolerance": TOLERANCE, "authority": ctx["refs"]["a97_readset"],
        "prepared_manifest": ctx["refs"]["prepared_manifest"], "original_B_release": ctx["refs"]["original_B_release"],
        "original_B_oracle_receipt": ctx["prior_oracle_ref"], "preferred_comparator": "Frozen B numeric_equal",
    })
    evidence.update(input_pins=ctx["pinned"], original_source_readset=ctx["refs"]["a97_readset"],
        original_index=ctx["case"]["prep_index"], prepared_parts=ctx["files"], public_references=refs,
        original_b_bootstrap=bootstrap, original_B_release=ctx["refs"]["original_B_release"],
        source_calculation_receipts=ctx["terminal_receipts"], original_B_axes=ctx["axis_summary"],
        prepared_index_range=ctx["index"]["accepted_range"])
    observations, totals = read_frames(ctx, controls, b80, transport, cal, evidence)
    evidence["prepared_actual_totals"] = dict(totals)
    expected, trace = expectations(ctx, b71, formula, observations, cal, dates, archives)
    evidence["independent_dependency_trace_digest"] = trace
    evidence["input_and_formula_pins"] = list(controls.pins.values())
    record(work / "CONTRACTS.json", contracts)
    with (work / "EXPECTED.jsonl").open("xb") as out:
        for key in sorted(expected):
            out.write(wire(expected[key]) + b"\n")
        out.flush()
        os.fsync(out.fileno())
    sealed = guard.read(work / "EXPECTED.jsonl")
    evidence["independent_expected_before_candidate_bytes"] = guard.raw_pin(work / "EXPECTED.jsonl", sealed)
    evidence["sealed_local"] = datetime.now().astimezone().isoformat()
    frozen_rows = [json.loads(line) for line in sealed.splitlines()]
    expected = {tuple(row["key"]): row for row in frozen_rows}
    need(len(frozen_rows) == len(expected) == guard.NEW_KEYS, "SEALED_ALL_3660_INDEPENDENT_EXPECTATIONS")
    need({Path(p) for p in guard.READ_BODY} == guard.ALLOW_BODY and all(n == 1 for n in guard.READ_BODY.values()),
         "INDEPENDENT_EVIDENCE_PRECEDES_CANDIDATE_BODY_OPENS")
    record(work / "PREDICTION_SEAL.json", {
        "expected": evidence["independent_expected_before_candidate_bytes"], "rows": len(expected),
        "sealed_local": evidence["sealed_local"], "binary_opens_before_candidate": dict(guard.READ_BODY),
    })
    kernel_ref = ctx["policy"]["code"]["b108"]
    kernel = module("_supp_frozen_B108", kernel_ref["path"], controls.get(kernel_ref["path"], kernel_ref))
    evidence["decoder_binding"] = kernel_ref
    comparisons = read_candidate(ctx, kernel, expected, evidence)
    record(work / "COMPARISONS.json", comparisons)
    summary = {}
    for part in PARTS:
        rows = [r for r in comparisons if r["part"] == part]
        numerics = [r for r in rows if r["abs_error"] is not None]
        peak = max(numerics, key=lambda r: r["abs_error"])
        summary[part] = dict(keys=len(rows), expected_states=dict(Counter(r["expected_state"] for r in rows)),
            actual_states=dict(Counter(r["actual_state"] for r in rows)), finite_compared=len(numerics),
            exact_float64_bits=sum(r["exact_bits"] for r in numerics),
            differing_rows=sum(bool(r["differences"]) for r in rows),
            value_differences=sum("raw_value" in r["differences"] for r in rows),
            state_differences=sum("state" in r["differences"] for r in rows),
            diagnostic_reason_text_differences=sum(not r["reason_text_equal"] for r in rows),
            maximum_absolute_error=peak["abs_error"],
            maximum_error_key=peak["key"], maximum_error_key_tolerance=peak["tolerance"])
    reason_pairs = Counter((r["expected_state"], r["expected_reason"], r["actual_reason"])
                           for r in comparisons if not r["reason_text_equal"])
    evidence.update(summary=summary, tolerance=TOLERANCE, formal_credit_delta=0,
        differing_diagnostic_text_pairs=[
            dict(state=state, independent_reason=expected, candidate_reason=actual, keys=count)
            for (state, expected, actual), count in reason_pairs.items()
        ],
        candidate_admission="review by parent chat", original_frozen_B_sample_delta=0,
        unknowns=["Actual historical vendor publication and project receipt timestamps",
                  "Candidate formal acceptance and original lone-owner B receipt",
                  "This run compares values and states, plus listed formula metadata and modeled clocks. "
                  "The independent graph was calculated for the frozen formulas, but graph equality is outside this supplement."],
        exact_approved_and_observed_body_paths=sorted(map(str, guard.ALLOW_BODY)))
    need(set(guard.READ_BODY) == set(evidence["exact_approved_and_observed_body_paths"])
         and set(guard.READ_BODY.values()) == {1} and not guard.DENIED, "EXACT_ONCE_AUTHORIZED_BODY_OPENS")
    need(len(evidence["comparison_negative_tests"]) == 10, "BOTH_BLOCKS_FIVE_NEGATIVE_CONTROLS")
    return 1 if any(row["differing_rows"] for row in summary.values()) else 0


def main():
    label, = sys.argv[1:]
    work = HERE / label
    need(work.parent == HERE and work.resolve() == work and not work.exists(), "NEW_PRIVATE_ATTEMPT_REQUIRED")
    sys.addaudithook(guard.audit)
    work.mkdir(mode=0o700)
    start = time.monotonic()
    evidence = dict(scope=CURRENT, pid=os.getpid(), argv=[sys.executable, "-B", "-u", *sys.argv],
        started_local=datetime.now().astimezone().isoformat(), verifier_source=guard.pin(Path(__file__).resolve()),
        range_reads=[], scope_negative_tests=[])
    try:
        status = run(work, evidence)
        evidence["status"] = "FAIL_DIFFERENCES" if status else "PASS_SUPPLEMENTAL_INDEPENDENT_VALUES_AND_STATES"
    except Exception:
        evidence["failure"] = traceback.format_exc()
        if not (work / "PREDICTION_SEAL.json").is_file():
            evidence["unverified_keys"] = guard.NEW_KEYS
        print(evidence["failure"], flush=True)
        evidence["status"] = "FAIL_INCOMPLETE_EVIDENCE"
        status = 1
    evidence.update(elapsed_seconds=time.monotonic() - start, peak_rss_bytes=guard.peak(),
        read_open_counts=dict(guard.READ_BODY), denied_body_opens=guard.DENIED,
        finished_local=datetime.now().astimezone().isoformat(), requested_exit=status,
        runtime=dict(python=sys.version, pyarrow=pa.__version__))
    record(work / "RESULT.json", evidence)
    need(sum(p.stat().st_size for p in work.iterdir()) < BUDGET, "ORIGINAL_OUTPUT_BUDGET")
    print(json.dumps({"status": evidence["status"], "summary": evidence.get("summary")}, ensure_ascii=False))
    return status


if __name__ == "__main__":
    raise SystemExit(main())
