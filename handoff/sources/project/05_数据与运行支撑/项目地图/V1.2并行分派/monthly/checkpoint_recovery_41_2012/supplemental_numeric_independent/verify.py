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

guard.HERE = HERE
guard.ALLOW_BODY.clear()
CURRENT = "month61.41.2012"
PARTS = ("H2_06", "H2_07")
KEY_COUNTS = {"H2_06": 1830, "H2_07": 1098}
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
    inputs = {key: checked(ref) for key, ref in pinned.items()}
    refs = inputs["prefix_provenance"]
    case, = (c for c in inputs["checkpoint_review"]["checkpoint_cases"] if c["scope"] == CURRENT)
    old_node = checked(case["old_node"])
    policy = checked(old_node["execution_scope"])
    chosen = policy["annual"][CURRENT]
    need(chosen == {
        "expected_ready": refs["original_B_ready"], "input_acceptance": refs["original_B_input_acceptance"],
        "oracle_scope": refs["original_B_release"],
    } and policy["code"] == refs["a92_code_and_b_oracle"], "ORIGINAL_TASK_AUTHORIZATION_JOIN")
    plan = checked(case["plan"])
    authority = checked(case["source_readset"])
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
    year, = (row for row in authority["years"] if row["year"] == 2012)
    exact = plan["exact_scope"]
    start, output, exit_note, mixed = (inputs[k] for k in ("candidate_start", "candidate_output",
                                                          "candidate_exit", "candidate_mixed_B"))
    base = authority["base_readset"]
    files = base["parts"]
    need(case["source_readset"] == refs["a97_readset"] and case["frozen_expected_ready"] == chosen["expected_ready"]
         and authority["input_index"] == case["prep_index"] and authority["overlay"] is None
         and (exact["bucket"], exact["year"]) == (authority["bucket"], 2012) == (41, 2012)
         and authority["source_ids"] == exact["source_ids"] == prior_scope["sources"]
         and prepared["no_fallback_to_source"] is True and prepared["run_id"] == complete["run_id"] == index["run_id"]
         and complete["controls"].count(case["prep_index"]) == 1 and index["blocking_input_issues"] is False
         and metadata["status"] == "PASS_D78_ALL60_NATIVE_SCOPE_AND_LINKED_METADATA_ONLY"
         and any(row["bucket"] == 41 and row["cache_manifest"] == authority["base_input_manifest"]
                 for row in metadata["per_bucket"])
         and files == [group["facts"] for group in complete["source_groups"]]
         == release["prepared_parts"] == prior_scope["exact_prepared_parts"]
         and complete["public_references"] == base["public_reference_pins"] == release["public_reference_pins"]
         == prior_scope["public_reference_pins"], "FROZEN_D74_A97_B101_SOURCE_CHAIN")
    need(release["status"] == "OWNED_EXACT_B101_ORDINARY_BUCKET_CALCULATION_CHECK_ONLY"
         and release["adapter"] == policy["code"]["oracle"] and release["scope"] == ready["scope"]
         and release["phases"] == ["input", "expected", "readback"] and release["threads"] == 2
         and release["effects"] is release["original_source_opens"] is release["production_result_opens"] is False
         and ready["status"] == "EXPECTED_READY" and prior_input["status"] == "PASS_INPUT_ONLY"
         and prior_readback["status"] == "PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES"
         and all(x["release_sha256"] == chosen["oracle_scope"]["sha256"]
                 for x in (ready, prior_input, prior_oracle, prior_readback))
         and prior_oracle["fixed_tolerance"] == TOLERANCE
         and prior_scope["source_readset"] == case["source_readset"]
         and prior_input["D75_manifest_sha256"] == authority["base_input_manifest"]["sha256"],
         "FROZEN_B_SCOPE_AND_FORMULA_AUTHORITY")
    need(start["scope"] == output["scope"] == mixed["scope"] == CURRENT
         and start["original_plan"] == output["source_plan"] == mixed["original_plan"] == case["plan"]
         and start["original_scope"] == output["original_frozen_scope"] == case["scope_ref"]
         and output["input_manifest"] == authority["base_input_manifest"]
         and start["original_logical_id_reference"] == old_node["identity"]
         and start["original_launcher"] == policy["code"]["launcher"]
         and start["original_a92_calculation_id_reference"] == output["calculation_identity"]
         and output["new_keys"] == 2928 and output["formal_credit_delta"] == 0
         and {Path(r["path"]).parent.name for r in output["new_commits"]} == set(PARTS)
         and mixed["status"] == "PASS_PRIVATE_MIXED_SOURCE_FULL_B_COMPARISON_CANDIDATE_ONLY"
         and mixed["sample_keys_in_new_parts"] == dict.fromkeys(PARTS, 0)
         and mixed["private_compute_exit"] == pinned["candidate_exit"]
         and mixed["private_compute_output"] == pinned["candidate_output"]
         and start["pid"] == exit_note["pid"] and exit_note["exit"] == 0 and exit_note["reason"] is None,
         "ACTUAL_CANDIDATE_EXIT_AND_CUSTODY_JOIN")

    nodes = {f'H2_{n["sequence"]:02d}': n for n in plan["phase_keys"]["H2"]["microbatches"]}
    blocks = {part: nodes[part] for part in PARTS}
    need(start["missing"] == blocks and case["remaining_parts"] == KEY_COUNTS
         and not set(PARTS) & set(case["parts"]), "ONLY_TWO_FROZEN_MISSING_PARTS")
    owners = {n: part for part, node in blocks.items() for n in node["native_ids"]}
    need(len(owners) == 8, "EXACT_EIGHT_AUTHORIZED_SECURITIES")
    periods = plan["phase_keys"]["H2"]["periods"]
    keys = {part: sorted((p, n, sid, "raw") for p in periods for n in exact["membership"][p] if owners.get(n) == part
                         for sid in exact["source_ids"]) for part in PARTS}
    for part, part_keys in keys.items():
        need(len(part_keys) == KEY_COUNTS[part]
             and hashlib.sha256(wire(part_keys)).hexdigest() == blocks[part]["expected_canonical_key_sha256"],
             "FROZEN_SUPPLEMENTAL_KEY_SELECTION:" + part)
    baseline = prior_scope["years"]["2012"]
    ready_year = ready["years"]["2012"]
    prior_keys = set(map(tuple, baseline["sample"]))
    need(len(prior_keys) == baseline["sample_keys"] == ready_year["sample_keys"] == mixed["whole_year"]["numerical_keys"] == 1464
         and hashlib.sha256(wire(baseline["sample"])).hexdigest() == baseline["sample_key_sha256"]
         == ready_year["sample_keys_sha256"] == year["sample_keys_sha256"]
         and exact["canonical_keys_sha256"] == ready_year["full_key_sha256"] == year["full_key_sha256"]
         and not prior_keys & set(keys[PARTS[0]] + keys[PARTS[1]]), "ORIGINAL_B_SET_DISJOINT")
    caps = {n: max(exact["scheduled_clocks"][p]["observation_endpoint"] for p in exact["months"]
                   if n in exact["membership"][p]) for n in owners}

    actual_groups = {(v["path"], v["cache_rg"]): v for v in start["authorized_native_groups"]}
    original_actual = {(v["path"], v["cache_rg"]): v for v in output["calculation_io"]["owned_native_events"]}
    scheduled = {(files[v[1]]["path"], v[2]): v for v in base["production_union_frames"] if v[0] in owners}
    groups = defaultdict(list)
    for native, cap in caps.items():
        need(cap <= base["production_native_caps"][str(native)], "NATIVE_OUTSIDE_ORIGINAL_CAP")
        for v in index["observations"][str(native)]["windows"]:
            if v["day_start"] > cap:
                continue
            k = v["path"], v["cache_row_group"]
            ordinal = v["source_group"]
            planned = [native, ordinal, k[1], v["rows"], v["day_start"], v["day_end"], v["hash"]]
            need(scheduled.get(k) == planned and files[ordinal]["path"] == k[0]
                 and files[ordinal]["sha256"] == v["part_sha256"]
                 and actual_groups.get(k) == dict(path=k[0], cache_rg=k[1], native=native, sha256=v["hash"])
                 and original_actual[k]["logical_hash"] == v["hash"], "UNAUTHORIZED_WINDOW:" + str(k))
            groups[k[0]].append((native, v))
    group_keys = {(p, w["cache_row_group"]) for p, ws in groups.items() for _, w in ws}
    need(len(group_keys) == len(start["authorized_native_groups"]) == len(original_actual) == 88
         and group_keys == set(actual_groups) == set(original_actual)
         and set(groups) == {r["path"] for r in start["authorized_cache_parts"]}
         and start["authorized_cache_parts"] == sorted(files, key=lambda p: p["path"]), "EXACT_88_WINDOWS_11_FILES")
    return dict(pinned=pinned, case=case, plan=plan, exact=exact, year=year, blocks=blocks,
                keys=keys, owners=owners, caps=caps, groups=groups, files=files, index=index, complete=complete,
                prior_keys=baseline["sample"], prior_oracle=prior_oracle, prior_oracle_ref=prior_oracle_ref,
                b_input=prior_input, policy=policy, release=release, refs=refs, output=output, start=start,
                original_actual=original_actual, mixed=mixed)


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
    need(total["groups"] == 88 and all(observations.values()), "EVERY_AUTHORIZED_GROUP_AND_NATIVE_PRESENT")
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


def compare_row(actual, expected, numeric_equal):
    checks = {name: actual.get(name) == expected[name] for name in (
        "state", "source_version", "project_version", "unit_basis", "parameters", "raw_kind",
        "signal_available_at", "latest_input_available_at", "observation_endpoint",
    )}
    # Match the frozen B numerical and state contract. Its final comparison
    # does not require the independent derivation's diagnostic text to match.
    checks["raw_value"] = numeric_equal(actual["raw_value"], expected["raw_value"])
    checks["qual_model_clock"] = actual.get("qualification_model_clock") == expected["qualification_model_at"]
    checks["origin"] = actual.get("factor_input_origin") == actual.get("origin") == expected["origin"]
    checks["unobserved_dates_null"] = all(actual.get(name) is None for name in (
        "actual_published_at", "actual_available_at", "actual_qualification_published_at",
        "actual_published_available_at", "actual_historical_publication_at", "actual_historical_available_at",
    ))
    return [name for name, matches in checks.items() if not matches]


def read_candidate(ctx, kernel, expected, evidence):
    ranges = [[ctx["index"]["source_carriers"][f"1:{i}"][k] for k in ("start", "rows")]
              for i in range(len(ctx["files"]))]
    ready = ctx["refs"]["original_B_ready"]
    _, v = kernel.engine_for(dict(bucket=41, expected=ready, rows=ctx["b_input"]["prepared_sample_rows"],
               summary={"full_keys": 24644}, ranges=ranges, sample_total=ctx["prior_oracle"]["keys"],
               home=Path(ready["path"]).parent, year=2012))
    cross, axis, evidence["decoder_bootstrap_bytes"] = v.load_b72()
    control = axis.Control()
    geometry = cross.prepared_geometry(control)
    cmp, base, b66, core, codec, _ = cross.bootstrap(control)
    evidence["decoder_control_pins"] = control.events
    core_ref, = (r for r in control.events if r["path"] == core.__file__)
    evidence["frozen_comparison_core"] = core_ref
    budget = cmp.OutputReadBudget(v.CAPS["encoded"], v.CAPS["arrow"], guard.CAP, guard.peak)
    root = Path(ctx["start"]["result_dir"])
    commit_refs = ctx["output"]["new_commits"]
    members = {}
    for ref in commit_refs:
        c = checked(ref)
        need(Path(ref["path"]) == root / "baseline" / c["part"] / "commit.json"
             and c["part"] in PARTS and c["identity"] == ctx["output"]["calculation_identity"], "EXACT_CANDIDATE_COMMIT")
        for q in list(c["files"].values()) + c["coordinate_pins"]:
            p = Path(q["path"])
            need(members.setdefault(p, q) == q, "CANDIDATE_MEMBER_PIN_CHANGED")
        for q in c["coordinate_pins"]:
            marker = Path(q["path"]).with_suffix(".json")
            members[marker] = guard.pin(marker)
    need({p for p in members if p.suffix == ".parquet"} == {p for p in root.rglob("*.parquet")}
         and len([p for p in members if p.suffix == ".parquet"]) == 22, "EXACT_22_CANDIDATE_PARQUETS")
    guard.ALLOW_BODY.update(p for p in members if p.suffix == ".parquet")
    branch = cross.ScopedBranch(root, ctx["output"]["calculation_identity"], list(members.values()),
                                commit_refs, budget, len(PARTS))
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
                expected_latest_input_available_at=e["latest_input_available_at"],
                actual_latest_input_available_at=r["latest_input_available_at"],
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
    _, _, b80, _, b71, bootstrap = adapter.bootstrap(work, 41)
    need(bootstrap == ctx["b_input"]["code_bindings"] == ctx["prior_oracle"]["code_bindings"], "ORIGINAL_B_BOOTSTRAP")
    formula = b71.oracle_definitions(controls)
    _, parse, contracts, _, _ = formula
    refs = ctx["complete"]["public_references"]
    guard.ALLOW_BODY.update(Path(r["path"]) for r in refs.values())
    public = {name: guard.read(r["path"], r) for name, r in refs.items()}
    cal, dates = parse["parse_calendar"](next(v for n, v in public.items() if n.endswith(".gz")),
                                         "1997-12-31", "2025-12-31")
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
        "scope": CURRENT, "selection": "All planned H2 keys for the union of the eight authorized securities, sorted by key before candidate decode",
        "keys_by_part": ctx["keys"], "caps": ctx["caps"], "plan": ctx["case"]["plan"],
        "old_B_sample_count": len(ctx["prior_keys"]), "old_B_sample_overlap": 0,
        "tolerance": TOLERANCE, "authority": ctx["case"]["source_readset"],
        "prepared_manifest": ctx["refs"]["prepared_manifest"], "original_B_release": ctx["refs"]["original_B_release"],
        "original_B_oracle_receipt": ctx["prior_oracle_ref"], "preferred_comparator": "Frozen B numeric_equal",
    })
    evidence.update(input_pins=ctx["pinned"], original_source_readset=ctx["case"]["source_readset"],
        original_index=ctx["case"]["prep_index"], prepared_parts=ctx["files"], public_references=refs,
        original_b_bootstrap=bootstrap, original_B_release=ctx["refs"]["original_B_release"])
    observations, totals = read_frames(ctx, controls, b80, transport, cal, evidence)
    evidence["prepared_actual_totals"] = dict(totals)
    expected, trace = expectations(ctx, b71, formula, observations, cal, dates, archives)
    evidence["independent_dependency_trace_digest"] = trace
    evidence["input_and_formula_pins"] = list(controls.pins.values())
    record(work / "CONTRACTS.json", contracts)
    with (work / "EXPECTED.jsonl").open("xb") as out:
        for key in sorted(expected):
            out.write(wire(expected[key]) + b"\n")
    evidence["independent_expected_before_candidate_bytes"] = guard.pin(work / "EXPECTED.jsonl")
    need({Path(p) for p in guard.READ_BODY} == guard.ALLOW_BODY and all(n == 1 for n in guard.READ_BODY.values()),
         "INDEPENDENT_EVIDENCE_PRECEDES_CANDIDATE_BODY_OPENS")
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
    need(len(evidence["comparison_negative_tests"]) == 6, "BOTH_BLOCKS_THREE_STATES_NEGATIVE_CONTROLS")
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
