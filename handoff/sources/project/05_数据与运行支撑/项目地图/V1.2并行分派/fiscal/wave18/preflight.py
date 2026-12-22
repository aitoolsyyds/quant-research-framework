"""Read-only evidence for the frozen 201902/201903 fiscal candidate. Output is stdout."""
from collections import Counter
from datetime import datetime, time, timezone
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

sys.dont_write_bytecode = True
HOME = Path(__file__).resolve().parent
WAVE17 = HOME.with_name("wave17")
sys.path.insert(0, str(WAVE17 / "formal_post_candidate"))
import accept_pair as previous

R, A = previous.R, previous.A
from contracts import ContractError, check_pin, compile_policy, load_plan, match_entry
import pyarrow as pa
import pyarrow.parquet as pq

SCOPE = "fiscal162.201902.201903"
PERIODS = ("201902", "201903")
BASE = (110, 42_303_384)
EXPECTED = {"201902": 384_750, "201903": 384_102}
NOTES = A.ROOT / "05_数据与运行支撑/项目地图/同步记录"
SHARADAR = A.FACTOR / "研究数据/Sharadar全历史_2026-12-01"
CROSS = HOME.parents[1] / "cross26/wave11"


def require(ok, why):
    if not ok:
        raise ValueError(why)


def bound(ref):
    return A.read(A.checked(ref))


def stamp(path):
    st = path.stat()
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def check_ledger(base):
    observed, proof = previous.native.check()
    terminal = bound(observed)
    wait = bound(terminal["parent_actual_wait"])
    actual_release = WAVE17 / "moderator_native_launch/MODERATOR_SAME_LOCK_RELEASE.json"
    release = A.read(actual_release)
    require(previous.native.wait_code(wait) == 0 and wait["source"] in {"ACTUAL_PARENT_WAIT", "OWN_SUBPROCESS_WAIT"}
            and all(p["exit_code"] == 0 for p in terminal["native"].values())
            and terminal["same_inode_wave15_closed"] and terminal["keys"] == 768_366
            and terminal["fixed_samples"] == 5_832 and terminal["fixed_differences"] == 0,
            "WAVE17_NATIVE_CLOSURE_INVALID")
    require({k: release[k] for k in ("path", "device", "inode")} == terminal["published_under_same_inode"] == R.lock_ref()
            and release["closed"] is True and release["acquired"] is True
            and release["native_parent_wait"] == terminal["parent_actual_wait"], "WAVE17_SAME_INODE_RELEASE_INVALID")
    official_path = WAVE17 / "formal_post_candidate/FORMAL_ACCEPTANCE.json"
    formal = A.read(official_path)
    require(formal["scope"] == previous.TASK and formal["status"] == "PASS_FISCAL_201812_201901_OFFICIAL"
            and formal["actual_native_terminal"] == observed and formal["repeat_added"] == 0
            and (formal["official_months"], formal["official_keys"]) == BASE, "WAVE17_FORMAL_RECEIPT_INVALID")
    adapter = previous.adapter_for(observed, proof)
    official = previous.stable_state(adapter, base)
    files = {p: A.pin(previous.CONTROL / p) for p in previous.L.NAMES}
    require(all(files[p]["sha256"] == sha256(raw).hexdigest() for p, raw in official["raw"].items()),
            "FORMAL_SNAPSHOT_CHANGED_RETRY")
    records = adapter.accepted_records(previous.T, base, official)
    event = [json.loads(line) for line in official["raw"][previous.L.EVENTS].splitlines()
             if previous.TASK.encode() in line or SCOPE.encode() in line]
    require(len(event) == 1 and event[0]["task_id"] == previous.TASK
            and event[0]["standalone_recovery"] == records[previous.TASK]["recovery"]
            and event[0]["accepted_keys"] == BASE[1] and event[0]["added_keys"] == 768_366
            and records[previous.TASK]["recovery"]["verification"] == proof
            and formal["formal_index"] == files[previous.L.INDEX]
            and SCOPE not in official["index"]["pairs"], "FORMAL_EVENT_INDEX_MISMATCH")
    require((len(official["official"]), sum(official["official"].values())) == BASE
            and set(PERIODS).isdisjoint(official["official"]), "FISCAL_BASELINE_OR_SCOPE_CHANGED")
    return official["official"], {
        "files": files, "current_months": BASE[0], "current_keys": BASE[1],
        "denominator_months": len(base["months"]), "denominator_keys": sum(v["total_keys"] for v in base["months"].values()),
        "wave17_formal_receipt": A.pin(official_path), "wave17_native": observed,
        "wave17_same_inode_release": A.pin(actual_release), "wave17_event_exactly_once": True,
        "wave17_recovery_identity": records[previous.TASK]["recovery"]["independent_recovery_identity"],
        "active_journal_observed": False,
    }


def queue_binding(base, official, policy_ref, policy):
    ready = A.read(A.QUEUE / "READY.json")
    config_path = A.checked(ready["config"])
    registry_path = A.checked(ready["registry"])
    original_config = A.checked(ready["original_config"])
    original_registry = A.checked(ready["original_registry"])
    config = A.read(config_path)
    outline = [t["id"] for t in config["tasks"] if t["id"] in ready["changed79"]]
    require(len(outline) == len(set(outline)) == 79
            and outline == [t["id"] for t in A.read(original_config)["tasks"] if t["id"] in ready["changed79"]],
            "FROZEN_QUEUE_ORDER_DRIFT")
    selected = [k for k in outline if k.split(".")[1:] in policy["fiscal_pairs"]
                and set(k.split(".")[1:]).isdisjoint(official)]
    require(selected[0] == SCOPE and outline[outline.index(SCOPE) - 1] == previous.TASK, "FIRST_FROZEN_CANDIDATE_DRIFT")
    require(all(set(k.split(".")[1:]) <= official.keys() for k in outline[:outline.index(SCOPE)]),
            "EARLIER_FROZEN_PAIR_NOT_ADOPTED")
    _, limits, nodes, _ = load_plan(config_path, registry_path, verify_inputs=False)
    node = nodes[SCOPE]
    task = node["task"]
    identity = node["identity"]
    require(identity == base["nodes"][SCOPE]["identity"] == ready["changed79"][SCOPE]["new"], "FROZEN_IDENTITY_CHANGED")
    require(task["command"][6:8] == task["check_command"][6:8] == [policy_ref["path"], policy_ref["sha256"]]
            and task["resume_policy"] == "fresh_only" and task["max_attempts"] == 1, "FROZEN_TASK_POLICY_CHANGED")
    for ref in task["inputs"]:
        check_pin(ref)
    live = A.scheduler_capture()
    row = live["tasks"][SCOPE]
    require(row["identity"] == identity and row["state"] == "pending" and row["phase"] == "compute"
            and row["compute_attempts"] == row["check_attempts"] == row["calculated"] == 0
            and all(row[k] is None for k in ("pid", "claim_token", "receipt", "result_identity")), "ORIGINAL_TASK_NOT_FRESH")
    out = Path(task["outputs"][0])
    attempt = A.LIVE / "attempts" / SCOPE
    require(out.resolve() == out and attempt.resolve() == attempt and not out.exists() and not attempt.exists()
            and not list(HOME.glob("run-*")), "EXISTING_OUTPUT_OR_ATTEMPT_PRESERVE")
    ps = subprocess.check_output(["/bin/ps", "-ww", "-axo", "pid=,stat=,command="], text=True, timeout=6)
    native_matches = [line.split(maxsplit=2)[0] for line in ps.splitlines()
                      if SCOPE in line and "python" in line.split(maxsplit=3)[2].lower()
                      and not line.split(maxsplit=2)[1].startswith("Z")]
    require(not native_matches, "CANDIDATE_PROCESS_FOUND")
    historical_pause = A.read(HOME.with_name("wave5") / "LIVE_READBACK.json")
    frozen_pgroups = {54806, 67237, 67240}
    groups = {str(pid): value for pid, value in A.ps_members(frozen_pgroups).items()}
    old_owner_preserved = groups == historical_pause["observed_process_members"]
    _, _, _, entries = compile_policy(A.read(registry_path))
    fiscal_limit = limits["classes"][task["resource_class"]]
    check_limit = limits["classes"][task.get("check_resource_class", "comparison")]
    registrations = {}
    for role, argv, cap in (("compute", task["command"], fiscal_limit), ("check", task["check_command"], check_limit)):
        registrations[role] = match_entry(entries, role, argv, task["cwd"], cap, task["timeout_seconds"])
    altered = task["command"][:-1] + [str(HOME / "run-001/output")]
    try:
        match_entry(entries, "compute", altered, task["cwd"], fiscal_limit, task["timeout_seconds"])
    except ContractError as exc:
        require(str(exc) == "UNREGISTERED_OR_AMBIGUOUS_COMPUTE_ARGV", str(exc))
        registry_refusal = str(exc)
    else:
        raise ValueError("REGISTRY_ACCEPTED_REWRITTEN_OUTPUT")
    return task, {
        "ready": A.pin(A.QUEUE / "READY.json"), "config": ready["config"], "registry": ready["registry"],
        "original_config": A.pin(original_config), "original_registry": A.pin(original_registry),
        "original_index_zero_based": outline.index(SCOPE), "frozen_versioned_rows": len(outline),
        "previous_pair_in_frozen_sequence": previous.TASK, "first_missing_candidates": selected[:5],
        "identity": identity, "original_row": row, "original_scheduler_paused_flag": live["paused"],
        "original_pause_generation": live["generation"],
        "old_OS_process_group_matches_historical_snapshot": old_owner_preserved,
        "old_OS_process_group_states": groups,
        "do_not_resume_old_scheduler_or_treat_sqlite_flag_as_lease": True,
        "original_output": str(out), "original_attempt_root": str(attempt),
        "original_output_and_attempt_absent": True, "active_candidate_pids": native_matches,
        "compute_argv": task["command"], "check_argv": task["check_command"], "cwd": task["cwd"],
        "registry_role_entries": registrations, "registry_rewritten_output_refusal": registry_refusal,
        "resource_classes": {"compute": fiscal_limit, "check": check_limit}, "task_timeout_seconds": task["timeout_seconds"],
        "resume_policy": task["resume_policy"], "max_attempts": task["max_attempts"],
        "commands_for_controller_review_only": True,
    }


def run_native_preflight(task, expected_ready):
    argv = task["command"][:-1]
    argv[4] = "preflight"
    def invoke(command):
        return subprocess.run(command, cwd=task["cwd"], capture_output=True, text=True, timeout=30, check=False)
    positive = invoke(argv)
    archived = A.QUEUE / f"{SCOPE}.preflight.log"
    native = json.loads(positive.stdout)
    require(positive.returncode == 0 and not positive.stderr and native == A.read(archived)
            and native["periods"] == list(PERIODS) and native["scope"] == SCOPE
            and native["keys"] == sum(EXPECTED.values()) and native["ready"] == expected_ready
            and native["effects"] is False and native["numeric_body_opens"] == 0,
            "FROZEN_NATIVE_PREFLIGHT_MISMATCH")
    unregistered = argv.copy()
    unregistered[5] = "fiscal162.201902.201904"
    denial = invoke(unregistered)
    require(denial.returncode != 0 and "fiscal_unregistered_scope" in denial.stderr and not denial.stdout,
            "NATIVE_UNREGISTERED_SCOPE_NOT_REFUSED")
    return {
        "argv": argv, "cwd": task["cwd"], "exit": positive.returncode, "stdout": native,
        "archived_stdout": A.pin(archived), "stdout_sha256": sha256(positive.stdout.encode()).hexdigest(),
        "unregistered_pair_rejection": {"argv": unregistered, "exit": denial.returncode,
                                        "stderr_last_line": denial.stderr.splitlines()[-1]},
    }


def source_cards(runtime, plans, sample_schedule):
    source_ref = runtime.provider.pins["D89_sources"]
    source_doc = bound(source_ref)
    cards = source_doc["all_162_individual_rows"]
    require(source_doc["status"] == "EXACT_FORMAL_SCHEDULE_METADATA_ONLY"
            and cards == runtime.plan["operator_cards"]
            and {c["source_id"] for c in cards} == set(sample_schedule["source_ids"])
            and len(cards) == len(sample_schedule["source_ids"]) == 162, "D89_C110_SOURCES_DRIFT")
    pinned_implementations = {}
    rows = []
    for card in cards:
        source = card["source_id"]
        require(all(source in plans[m]["sources"] for m in PERIODS) and
                runtime.stack.d51.base.UNITS[source]["components"] == ["raw_exact"], "UNAPPROVED_SOURCE_OR_COMPONENT")
        for field in ("formula_operator_pin", "formula_context_pin"):
            ref = card[field]
            if ref is None:
                require(field == "formula_context_pin", "REQUIRED_SOURCE_OPERATOR_PIN_MISSING")
                continue
            if ref["path"] not in pinned_implementations:
                A.checked(ref)
                pinned_implementations[ref["path"]] = ref
            require(pinned_implementations[ref["path"]] == ref, "SOURCE_IMPLEMENTATION_PIN_CONFLICT")
        rows.append({k: card[k] for k in ("source_id", "group", "source_version", "project_version", "dimensions",
                     "period_lag_contract", "effective_numeric_fields", "additional_validated_preparation_fields",
                     "formula_operator_pin", "formula_context_pin")} | {
                         "month_keys": {m: EXPECTED[m] // 162 for m in PERIODS},
                         "component": "raw_exact", "purpose": "local_frozen_calculation_correctness",
                     })
    handoff = SHARADAR / "DATA_HANDOFF.md"
    terms = SHARADAR / "source_docs/terms.html"
    require("已购买 Full History Bundle" in handoff.read_text() and terms.is_file(), "LOCAL_VENDOR_ENTITLEMENT_EVIDENCE_MISSING")
    return {
        "frozen_card_register": source_ref, "adopted_local_sharadar_delivery": A.pin(SHARADAR / "controller_acceptance.json"),
        "historical_entitlement_handoff": A.pin(handoff), "local_terms_snapshot": A.pin(terms),
        "current_provider_subscription_and_redistribution_verified": False,
        "scope": "Local adopted prepared cache only, calculation correctness; no raw-source read/pull, external transfer, or efficacy.",
        "row_count": len(rows), "operator_groups": dict(Counter(row["group"] for row in rows)),
        "formula_and_context_files": len(pinned_implementations), "rows": rows,
    }


def check_months(plan, plans, runtime, ready_refs, schedule, sample_schedule):
    out = {}
    qualification_ref = runtime.plan["qualification_grid"]
    qualification = bound(qualification_ref)
    native_clocks = {row["period"]: row for row in qualification["periods"]}
    require(qualification["strict_PIT"] is False and qualification["actual_source_publication"] is None,
            "A66_PUBLICATION_SCOPE_CHANGED")
    by_month = {row["period"]: row for row in schedule["months"]}
    sample_rows = {row["period"]: row for row in sample_schedule["months"]}
    require(schedule["status"] == "D104_PLANNED_ONLY" and (schedule["month_count"], schedule["keys"]) == (192, 79_327_674)
            and sample_schedule["key_schema"] == ["security_id", "source_id", "period_id", "component_id"],
            "D104_C110_REGISTER_CHANGED")
    sources = sample_schedule["source_ids"]
    for m in PERIODS:
        ceiling, d104, c110 = plan["months"][m], by_month[m], sample_rows[m]
        ready = bound(ready_refs[m])
        b = ready["months"][m]
        require(ready["status"] == "INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2" and ready["effects"] is False
                and (b["source_count"], b["native_count"], b["keys"]) == (162, 18, 2_916)
                and sum(b["states"].values()) == 2_916, "FIXED_B_SCOPE_CHANGED")
        clock = datetime.fromisoformat(d104["decision_at"])
        local_clock = clock.astimezone(ZoneInfo("America/New_York"))
        a66 = native_clocks[m]
        require(d104["decision_at"] == ceiling["decision_at"] == c110["score"] == b["decision_at"]
                == a66["stored_delayed_key_clock"]
                and d104["next_session_date"] == a66["next_session_decision_date"]
                and d104["source_observation_day"] == a66["month_end_observation"]
                and local_clock.date().isoformat() == d104["next_session_date"]
                and local_clock.time() == time(16, 0, 1) and d104["source_observation_day"] < d104["next_session_date"],
                "FROZEN_DECISION_CLOCK_CHANGED")
        targets = set(ceiling["targets"])
        natives = [f"SHARADAR:{n}" for n in c110["sample_native_ids"]]
        fixed = sorted((n, s, m, "raw_exact") for n in natives for s in sources)
        tab_digest = sha256("".join("\t".join(key) + "\n" for key in fixed).encode()).hexdigest()
        key_digest = sha256(json.dumps(fixed, separators=(",", ":")).encode()).hexdigest()
        require(len(targets) == d104["eligible_natives"] == c110["full_eligible_natives"]
                and len(set(fixed)) == c110["sample_keys"] == 2_916 and set(natives) <= targets
                and natives == ceiling["sample_natives"]
                and tab_digest == c110["key_sha256"] == b["c110_tab_key_sha256"]
                and key_digest == b["expected_key_sha256"] == ceiling["sample_key_sha256"],
                "FROZEN_SAMPLE_AXIS_OR_HASH_CHANGED")
        body = b["expected_rows"]
        expected_path = A.GOAL / "fiscal_annual_overlap_full_audit/slice_201901_201903/expected_candidate" / f"{m}.ndjson.gz"
        require(Path(body["path"]) == expected_path and A.checked(body) == expected_path, "B_EXPECTED_CHECKSUM_MISMATCH")
        layout = runtime.provider.bucket.layout(plans[m])
        counts = Counter(int(native.split(":")[1]) % 64 for native in targets)
        require(set(layout) == set(counts) == set(range(64)) and
                set().union(*map(set, layout.values())) == targets
                and all(len(set(layout[n])) == len(layout[n]) == counts[n]
                        and all(int(v.split(":")[1]) % 64 == n for v in layout[n]) for n in layout),
                "NATIVE_MOD64_LAYOUT_DRIFT")
        require(d104["total_keys"] == sum(d104["keys_by_group"].values()) == c110["full_scope_keys"]
                == len(targets) * 162 == EXPECTED[m] == ceiling["total_keys"], "MONTH_KEY_COUNT_DRIFT")
        out[m] = d104 | {
            "A66_qualification_clock_pin": qualification_ref,
            "new_york_clock": local_clock.isoformat(), "structural_key_sha256": ceiling["key_sha256"],
            "buckets": [{"bucket": i, "native_count": counts[i], "keys": counts[i] * 162} for i in range(64)],
            "sample_native_ids": c110["sample_native_ids"], "sample_keys": len(fixed), "sample_key_sha256": key_digest,
            "c110_tsv_key_sha256": tab_digest, "predeclared_B_states": b["states"],
            "B_ready": ready_refs[m], "B_expected_gzip_checksum": body,
        }
    return out


def parquet_footer(path, byte_count):
    current = stamp(path)
    require(current[2] == byte_count, "PREPARED_FILE_LENGTH_CHANGED")
    with path.open("rb", buffering=0) as stream:
        header = stream.read(4)
        stream.seek(-8, os.SEEK_END)
        trailer = stream.read(8)
        footer_bytes = int.from_bytes(trailer[:4], "little")
        require(header == trailer[4:] == b"PAR1" and 0 < footer_bytes <= byte_count - 12,
                "INVALID_PREPARED_PARQUET_FOOTER")
        stream.seek(-8 - footer_bytes, os.SEEK_END)
        footer = stream.read(footer_bytes)
    require(len(footer) == footer_bytes and current == stamp(path), "PREPARED_FILE_MOVED_DURING_READ")
    # Arrow sees a synthetic footer-only buffer. No file handle or page data is given to Arrow.
    meta = pq.read_metadata(pa.BufferReader(header + footer + trailer))
    return meta, {"footer_sha256": sha256(footer).hexdigest(), "footer_bytes": footer_bytes,
                  "rows": meta.num_rows, "row_groups": meta.num_row_groups,
                  "bytes_read": len(footer) + 12}


def prepared_evidence(plan, runtime):
    staged = A.read(WAVE17 / "STAGING.json")
    finished_ref = A.pin(WAVE17 / "VERIFICATION.json")
    finished = bound(finished_ref)
    require(finished["scope"] == previous.TASK and finished["staged"] == A.pin(WAVE17 / "STAGING.json")
            and plan["prepared"] == staged["prepared_manifest"], "WAVE17_PREPARED_MAP_MISMATCH")
    trace_ref = finished["observed_approved_io"]["compute_ledger"]
    trace_path = A.checked(trace_ref)
    returned = [{k: row[k] for k in ("path", "bytes", "sha256")} for row in R.read_lines(trace_path)
                if row["event"] == "PREPARED_RETURNED"]
    manifest = {p["path"]: p for p in plan["prepared"]}
    d92_path = A.checked(runtime.provider.pins["D92_manifest"])
    binding_path = d92_path.with_name("D91独立结构验收绑定.json")
    d92_binding = A.read(binding_path)
    accepted_ref = d92_binding["independently_accepted_prepared_structure_receipt"]
    accepted = bound(accepted_ref)
    require(d92_binding["D91_index"] == runtime.plan["d91_index"]
            and d92_binding["D92_existing_manifest"] == runtime.provider.pins["D92_manifest"]
            and d92_binding["readset"] == runtime.provider.pins["D92_plan"]
            and d92_binding["prepared_objects"] == 709 and d92_binding["prepared_bytes"] == 350_760_923
            and accepted["combined_parts"] == 177 and accepted["combined_retained_rows"] == 874_071
            and accepted["original_source_reopened"] is False, "D91_INPUT_SCOPE_ACCEPTANCE_DRIFT")
    require(len(returned) == len(manifest) == 709 and {p["path"]: p for p in returned} == manifest
            and sum(p["bytes"] for p in returned) == plan["read_once_prepared_bytes"] == 350_760_923,
            "WAVE17_ACTUAL_CACHE_BYTES_NOT_EXACT")
    parts = runtime.plan["prepared_reads"]["parts"]
    d91 = bound(runtime.plan["d91_index"])
    require(len(parts) == len(d91["ordered_parts"]) == d91["total_physical_parts"] == 177
            and {part["part_id"] for part in parts} == {part["part_id"] for part in d91["ordered_parts"]},
            "D91_PART_COUNT_OR_IDS_CHANGED")
    fields = set(runtime.plan["numeric_fields"])
    required = {
        "facts": fields | {"date", "dimension", "reportperiod", "parquet_physical_ordinal",
                           "native_security_id", "public_date", "revision_state", "history_use_restriction"},
        "keys": {"parquet_physical_ordinal", "k0", "k1", "k2", "k3",
                 "d90_selection_state", "source_key_context_equal"},
        "quality": fields | {f"domain__{field}" for field in fields} |
                   {"date", "domain__date", "parquet_physical_ordinal"},
    }
    index_by_part = {row["part_id"]: row for row in d91["ordered_parts"]}
    checked = {runtime.plan["reference_snapshot"]["path"]}
    headers = {}
    totals = Counter()
    shards = []
    for part in parts:
        commit = bound(part["commit"])
        index_row = index_by_part[part["part_id"]]
        require(commit["status"] == "COMPLETE_SHARED_FISCAL_INPUT_TAPE"
                and commit["part_id"] == part["part_id"]
                and commit["ordinal_range"] == part["physical_ordinal_range"] == index_row["ordinal_range"]
                and index_row["commit"] == part["commit"] and index_row["rows"] == part["rows"]
                and set(commit["files"]) == set(part["files"]) == {*required, "report_context"},
                "D90_D91_PART_COMMIT_CHANGED")
        rec = {"part_id": part["part_id"], "ordinals": part["physical_ordinal_range"], "commit": part["commit"],
               "files": {}}
        for role, ref in part["files"].items():
            registered = commit["files"][role]
            require(registered["rows"] == part["rows"] and all(registered[k] == v for k, v in ref.items()),
                    "D90_D91_COMMIT_FILE_PIN_CHANGED")
            path = Path(ref["path"])
            canonical_parent = Path(part["commit"]["path"]).parent
            require(path == path.resolve() and path.parent == canonical_parent and path.stat().st_size == ref["bytes"]
                    and manifest.get(str(path)) == ref and str(path) not in checked, "PREPARED_EXACT_PATH_OR_LENGTH_CHANGED")
            checked.add(str(path))
            rec["files"][role] = ref.copy()
            if role in required:
                meta, details = parquet_footer(path, ref["bytes"])
                columns = meta.schema.names
                require(meta.num_rows == part["rows"] and required[role] <= set(columns), "PREPARED_FOOTER_SCHEMA_OR_ROWS_CHANGED")
                require(headers.setdefault(role, str(meta.schema.to_arrow_schema())) == str(meta.schema.to_arrow_schema()),
                        "PREPARED_PER_ROLE_SCHEMA_DRIFT")
                rec["files"][role]["observed_footer"] = details
                totals["footer_files"] += 1
                totals["footer_bytes_read_including_magic"] += details["bytes_read"]
                totals[f"{role}_rows"] += meta.num_rows
            else:
                totals["report_context_stat_only"] += 1
        shards.append(rec)
    cache = runtime.plan["reference_snapshot"]
    cache_path = Path(cache["path"])
    require(checked == manifest.keys() and cache_path.resolve() == cache_path and cache_path.stat().st_size == cache["bytes"]
            and totals["footer_files"] == 531 and totals["report_context_stat_only"] == 177
            and totals["facts_rows"] == totals["keys_rows"] == totals["quality_rows"] == d91["retained_total"],
            "PREPARED_INPUT_CENSUS_CHANGED")
    return {
        "D91_index": runtime.plan["d91_index"], "D92_prepared_readset_binding": A.pin(binding_path),
        "D91_independent_structure_acceptance": accepted_ref, "wave17_actual_compute_trace": trace_ref,
        "wave17_verification": finished_ref, "files": len(manifest), "production_single_pass_bytes": 350_760_923,
        "input_full_content_hash_rechecked_this_turn": False, "full_hash_basis": "Exact Wave17 actual read-once pins",
        "raw_source_data_files_opened": 0, "prepared_numeric_pages_opened": 0,
        "B_expected_gzip_files_hashed_no_decode": 2, "footer_observations": dict(totals),
        "reference_snapshot_stat_only": cache, "shards": shards, "arrow_schemas": headers,
    }


def cross_observation(scope, record, lock, resources):
    """Observe the reviewed V3 successor if the mother chat has started it."""
    board = CROSS / "moderator_096_104_launch"
    launch_path, acquired_path = board / "LAUNCH.json", CROSS / "LOCK_ACQUIRED.json"
    paths = {name: path for name, path in (
        ("signed_slot", CROSS / "COORDINATOR_SLOT_V3.json"),
        ("native_result", CROSS / "NATIVE_RESULT.json"),
        ("leaving", CROSS / "LEAVING_LOCK.json"),
        ("parent_wait", board / "WAIT.json"),
    )}
    observed = {"present": {name: path.is_file() for name, path in paths.items()},
                "actual_terminal_verified_by_this_preflight": False}
    if not (launch_path.is_file() and acquired_path.is_file() and paths["signed_slot"].is_file()):
        return observed
    launch, acquired, order = (A.read(path) for path in (launch_path, acquired_path, paths["signed_slot"]))
    require(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == order["task"] == acquired["task"] == scope
            and launch["pid"] == acquired["pid"] and launch["launcher"] == acquired["launcher"] == order["launcher"]
            and launch["slot"] == acquired["slot"] == A.pin(paths["signed_slot"])
            and A.checked(order["launcher"]) == CROSS / "board096_v3.py"
            and launch["original_pair_handoff"] == record["cross26"]["real_handoff"]
            and order["issuer_chat"] == record["controller"] and order["pair_result"] == record["daily_monthly_terminal"]
            and order["pair_parent_wait"] == record["paired_actual_parent_wait"]
            and order["pair_same_lock_release"] == record["paired_same_inode_released"]
            and (acquired["device"], acquired["inode"]) == (lock["device"], lock["inode"]),
            "ACTUAL_CROSS26_LAUNCH_IDENTITY_MISMATCH")
    parent_pid = launch["pid"]
    observed.update(launch=A.pin(launch_path), acquired=A.pin(acquired_path), signed_slot=launch["slot"], parent_pid=parent_pid,
                    exact_parent_process_present=A.process_identity(parent_pid) == tuple(acquired["identity"]),
                    parent_observed_on_original_inode=parent_pid in resources["open_descriptor_pids"])
    if not all(paths[name].is_file() for name in ("native_result", "leaving", "parent_wait")):
        return observed
    result, leaving, wait = (A.read(paths[name]) for name in ("native_result", "leaving", "parent_wait"))
    observed["parent_wait"] = A.pin(paths["parent_wait"])
    observed["parent_wait_exit"] = previous.native.wait_code(wait)
    if observed["parent_wait_exit"] != 0:
        return observed
    require(result["status"] == "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED" and result["task"] == wait["scope"] == scope
            and result["keys"] == 16_224 and result["fixed_state_samples"] == 20
            and result["finite_numeric_samples"] == result["formal_writes"] == result["formal_credit"] == 0
            and result["owner"] == order["output_owner"]
            and result["leaving"] == A.pin(paths["leaving"])
            and result["acquisition"] == leaving["acquisition"] == A.pin(acquired_path)
            and leaving["pid"] == wait["pid"] == parent_pid and wait["source"] == "ACTUAL_PARENT_WAIT"
            and (leaving["device"], leaving["inode"]) == (lock["device"], lock["inode"])
            and {k: result["lock_after"][k] for k in lock} == lock
            and not result["lock_after"]["acquired"] and parent_pid not in result["lock_after"]["observed_open_pids"]
            and A.checked(wait["stdout"]) == board / "native.stdout" and bound(wait["stdout"]) == result
            and A.checked(wait["stderr"]) == board / "native.stderr", "ACTUAL_CROSS26_TERMINAL_MISMATCH")
    exits = {}
    phase_pids = {parent_pid}
    for phase in ("compute", "check"):
        ref, = result["native_terminals"][phase]
        terminal = bound(ref)
        path = CROSS / "native" / scope / f"{phase}.launch.json"
        child = A.read(path)
        require(Path(ref["path"]) == path.with_name(f"{phase}.exit.json")
                and terminal["pid"] == child["pid"] and terminal["identity"] == child["identity"]
                and terminal["source"] == "OWN_SUBPROCESS_WAIT" and terminal["native_exit"] == 0
                and terminal["reason"] is None and A.process_identity(terminal["pid"]) != tuple(terminal["identity"]),
                "ACTUAL_CROSS26_CHILD_WAIT_MISMATCH")
        exits[phase] = ref
        phase_pids.add(terminal["pid"])
    for name in ("comparison", "completion"):
        require(A.checked(result[name]).is_relative_to(Path(result["owner"])), "CROSS26_RESULT_OUTSIDE_ORIGINAL_OWNER")
    latest = R.resources()
    require(phase_pids.isdisjoint(latest["open_descriptor_pids"])
            and A.process_identity(parent_pid) != tuple(acquired["identity"]), "CROSS26_SAME_INODE_RELEASE_NOT_OBSERVED")
    return observed | {"actual_terminal_verified_by_this_preflight": True, "native_exits": exits,
                       "native_result": A.pin(paths["native_result"]), "same_inode_leaving": A.pin(paths["leaving"]),
                       "same_inode_read_only_recheck": latest}


def predecessors(resources):
    source = NOTES / "2026-12-08_V1.2_日月两支终态与Cross26交接拒收.json"
    record = A.read(source)
    result = bound(record["daily_monthly_terminal"])
    wait = bound(record["paired_actual_parent_wait"])
    released = bound(record["paired_same_inode_released"])
    lock = R.lock_ref()
    require(result["status"] == "PASS_PAIR" and result["production"] is True and result["shared_fd_closed"] is True
            and result["drain"]["all_other_openers_gone"]
            and previous.native.wait_code(wait) == 0
            and released["native_parent_wait"] == record["paired_actual_parent_wait"]
            and released["closed"] and released["acquired"]
            and {k: released[k] for k in lock} == lock and all(p["native_exit"] == 0 for p in result["waits"].values()),
            "JOINT_TERMINAL_OR_SAME_LOCK_RELEASE_INVALID")
    acquisition = bound(result["acquisition"])
    require((acquisition["device"], acquisition["inode"]) == (lock["device"], lock["inode"]),
            "JOINT_ACQUISITION_INODE_MISMATCH")
    slot = A.read(Path(record["daily_monthly_terminal"]["path"]).with_name("JOINT_SLOT.json"))
    require("other39-daily6.59.2023" in json.dumps(slot) and "month61.36.2016" in json.dumps(slot), "JOINT_SCOPE_MISMATCH")
    for leg in result["business"].values():
        A.checked(leg["result"])
        A.checked(leg["receipt"])
        for exit_ref in leg["exits"]:
            A.checked(exit_ref)
    cross = record["cross26"]
    contract = bound(cross["old_prepared_contract"])
    require(contract["task"] == cross["next_scope"] == "cross26.00.2016.segment.096_104"
            and cross["actual_refusal"] == "FISCAL_RELEASE_OUTSIDE_REGISTERED_AREA",
            "CROSS26_REFUSAL_SOURCE_MISMATCH")
    for field in ("real_handoff", "canonical_fiscal_envelope"):
        A.checked(cross[field])
    cross_plan = CROSS / "PREPARED_PLAN_096_104.json"
    plan = A.read(cross_plan)
    require(plan["expected_keys"] == 16_224, "CROSS26_PLAN_DRIFT")
    actual = cross_observation(cross["next_scope"], record, lock, resources)
    cross_done = actual["actual_terminal_verified_by_this_preflight"]
    wave18_order = HOME / "CONTROLLER_ORDER.json"
    unmet = []
    if "launch" not in actual:
        unmet.append("Original Cross26 handoff acceptance and mother-chat production slot for the exact segment and paired terminals.")
    if not cross_done:
        unmet.append("Cross26 original compute and check waits, parent actual wait, complete result, and same original inode release.")
    unmet.extend([
        "Mother-chat Wave18 staging review and a fresh exact production order for this scope and observed queue, including a valid time window.",
        "Re-read formal books and candidate absence, verify exact command and file pins, and observe no holders of the original lock at authorized launch.",
    ])
    return {
        "controller": record["controller"],
        "observed_chain": [previous.TASK, ["other39-daily6.59.2023", "month61.36.2016"], cross["next_scope"]],
        "mother_chat_controls_next_issuance": True, "controller_sync_evidence": A.pin(source),
        "joint": {"result": record["daily_monthly_terminal"], "actual_parent_wait": record["paired_actual_parent_wait"],
                  "same_inode_release": record["paired_same_inode_released"], "native_business_coverage": record["native_coverage"]},
        "cross26": {"historical_formal_entry_refusal": cross["actual_refusal"], "handoff_bound": cross["real_handoff"],
                    "rejected_fiscal_envelope": cross["canonical_fiscal_envelope"], "prior_continuation": cross["old_prepared_contract"],
                    "plan": A.pin(cross_plan), "expected_keys": plan["expected_keys"],
                    "production_output_owner": contract["owner"],
                    "production_owner_exists": Path(contract["owner"]).exists(), "current_native": actual},
        "wave18_controller_order_present": wave18_order.is_file(),
        "unmet_for_activation": unmet,
        "formal_admission": ("WAIT_FOR_WAVE18_CONTROLLER_ORDER" if cross_done
                             else "WAIT_FOR_ACTUAL_CROSS26_TERMINAL_AND_WAVE18_CONTROLLER_ORDER"),
    }


def main():
    require(__debug__, "PREFLIGHT_REQUIRES_UNOPTIMIZED_PYTHON")
    started = A.now()
    require(previous.native.FINAL.is_file(), "WAVE17_NATIVE_READBACK_REQUIRED")
    before = {name: stamp(previous.CONTROL / name) for name in previous.L.NAMES}
    require(not (previous.JOURNAL / "active.json").exists(), "FORMAL_JOURNAL_ACTIVE_RETRY")
    base = previous.T.lc.load()[0]["base"]
    official, ledger = check_ledger(base)
    policy_ref, policy, context = R.frozen.context()
    batch, old, runtime, plans, _, handle = context(policy, list(PERIODS), execution=True)
    calc = handle["calculation_plan"]
    require(calc["month_keys"] == sum(EXPECTED.values()) and calc["source_count"] == 162
            and handle["effects"] is False, "NATIVE_TWO_MONTH_SCOPE_CHANGED")
    task, queue = queue_binding(base, official, policy_ref, policy)
    native = run_native_preflight(task, handle["independent_ready"])
    schedule, samples = (bound(calc["inputs"][k]) for k in ("schedule", "sample_schedule"))
    months = check_months(calc, plans, runtime, handle["independent_ready"], schedule, samples)
    sources = source_cards(runtime, plans, samples)
    prepared = prepared_evidence(calc, runtime)
    resources = R.resources()
    caps = old.CAPS
    require(resources["shared_lock"] == R.lock_ref() and resources["lock_acquisition_attempted"] is False,
            "PRODUCTION_LOCK_INODE_CHANGED")
    resources["checked_physical_memory_floor"] = caps["rss_bytes"]
    resources["checked_disk_floor"] = caps["disk_reserve_bytes"] + caps["output_bytes"]
    resources["capacity_at_observation"] = (resources["available_memory_bytes"] >= resources["checked_physical_memory_floor"]
                                            and resources["available_disk_bytes"] >= resources["checked_disk_floor"])
    resources["limits"] = caps
    dependencies = predecessors(resources)
    require(before == {name: stamp(previous.CONTROL / name) for name in previous.L.NAMES}
            and not (previous.JOURNAL / "active.json").exists(), "FORMAL_SNAPSHOT_CHANGED_RETRY")
    out = {
        "status": "READ_ONLY_PREFLIGHT_PASSED_PRODUCTION_NOT_RELEASED", "at_start": started, "at_end": A.now(),
        "scope": SCOPE, "official_fiscal": ledger, "frozen_scheduler_binding": queue,
        "native_preflight": native, "frozen_months": months, "per_source_permissions": sources,
        "prepared_inputs": prepared, "observed_runtime_resources": resources, "production_dependencies": dependencies,
        "normal_implementation": {
            "adopted_policy": policy_ref, "versioned_adapter": A.pin(R.frozen.VERSIONED / "versioned.py"),
            "producer": A.pin(R.frozen.ADAPTER / "entry.py"),
            "checker": A.pin(R.frozen.ADAPTER / "check_fiscal.py"), "D111": handle["frozen_d111_entry"],
            "D117": policy["adapter_controls"]["fiscal"], "B_comparison": policy["adapter_controls"]["fiscal_comparator"],
            "schedule_and_metadata_inputs": calc["inputs"],
            "selected_source_clock": runtime.plan["source_filing_cut_definition"],
            "latest_in_memory_pruning_cutoff": calc["max_pruning_cutoff"],
            "wave17_supervisor_reference_only": A.pin(R.CODE),
            "wave17_no_order_refusal_reference": A.pin(WAVE17 / "no_order_preflight.log"),
            "wave18_supervised_entry_not_issued": True,
        },
        "target": {"keys": sum(EXPECTED.values()), "fixed_samples": 5_832, "buckets": 128,
                   "if_formally_accepted_months": 112, "if_formally_accepted_keys": BASE[1] + sum(EXPECTED.values()),
                   "actual_increment_seen": 0},
        "strict_publication_pit_verified": False, "all_keys_independent_arithmetic_verified_this_turn": False,
        "source_efficacy_authorized": False, "production_started": False, "formal_write": False, "clickup_write": False,
        "experience_release": {"sha256": "7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919",
                               "revision": 1, "applied": ["BASE-RESPONSE-STYLE"]},
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
