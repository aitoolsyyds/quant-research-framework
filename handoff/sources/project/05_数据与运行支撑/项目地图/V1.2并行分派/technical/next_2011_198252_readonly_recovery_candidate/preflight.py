"""Read only the original 2011/44/198252 metadata and original code probes."""
from collections import Counter
import importlib.util
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
SUPPORT = HERE.parent / "next_legacy_reuse_after_198060_candidate/preflight.py"
spec = importlib.util.spec_from_file_location("_price265_read_only", SUPPORT)
ro = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ro)
ro.protected_reads()

YEAR = "2011"
NATIVE = 198252
COMPONENTS = 316
OWNER = ro.GOAL / "technical2011_bucket44_v1"
LANE = ro.GOAL / "technical2011_bucket44_queue_2_v1"
OUT = OWNER / "runs" / str(NATIVE)
PRODUCT = OUT / str(NATIVE)
BODIES = PRODUCT / "source_frame"
C39 = ro.FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_有限窗口135共享上下文_v39"
C39_SHA = "a1ce1f7e534d0aa4135d3be89566e75c60ed60d88770237d1e18074062686f1e"
REGISTRY_SHA = "f6fabd674556895d21a12fd37a8f760c9e77512310490839d667904ad8318fb0"


def operator_probe(error_log, base, request):
    registry, source = C39 / "runtime_bindings.json", C39 / "component.py"
    ro.need((ro.pin(source)["sha256"], ro.pin(registry)["sha256"]) == (C39_SHA, REGISTRY_SHA),
            "CURRENT_C39_SOURCE_OR_REGISTRY_DRIFT")
    operator, = (r for r in ro.read(registry)["closure"]
                 if r["path"].endswith("A_OHLCV与递归组件_v3/dependencies.py"))
    canonical = Path(operator["path"])
    legacy_root = ro.PROJECT / "02_因子研究与量化选股"
    alias = legacy_root / canonical.relative_to(ro.FACTOR)
    failure = error_log.read_text().splitlines()[-1]
    ro.need(failure == "ValueError: UNPINNED_CODE:" + str(alias)
            and legacy_root.is_symlink() and legacy_root.resolve() == ro.FACTOR
            and alias.samefile(canonical) and ro.pin(canonical) == operator,
            "EXACT_HISTORICAL_FAILURE_AND_CANONICAL_OPERATOR_PIN_REQUIRED")
    _, _, runtime, _ = base.runtime(request)
    _, _, api, _, _, sources = runtime
    kernel = api.engine.finite
    ro.need(Path(kernel.__file__) == source and len(sources) == 265 and len(api.engine.seeds) == 77,
            "ORIGINAL_A_RUNTIME_DID_NOT_BIND_EXACT_C39")
    unknown = canonical.with_name("not_a_frozen_price265_operator.py")
    with api.engine.public.session():
        ro.need(kernel.module("dependencies", alias) is kernel.module("dependencies", canonical),
                "C39_ALIAS_MUST_LOAD_SAME_FROZEN_OPERATOR")
        try:
            kernel.module("dependencies", unknown)
        except ValueError as exc:
            ro.need(str(exc) == "UNPINNED_CODE:" + str(unknown), "C39_UNKNOWN_PATH_REJECTION_CHANGED")
        else:
            raise ValueError("UNKNOWN_OPERATOR_ACCEPTED")
    return {"failure": failure, "old_alias": str(alias), "canonical_operator": operator,
            "c39": ro.pin(source), "registry": ro.pin(registry),
            "same_device_inode": [canonical.stat().st_dev, canonical.stat().st_ino],
            "original_A_runtime_same_module": True, "unpinned_operator_rejected": True}


def old_runs(binding, kept, parts):
    logs = {}
    for path in OUT.glob("RUN_*.jsonl"):
        events = [json.loads(line) for line in path.read_bytes().splitlines()]
        first = events[0]
        ro.need(first["event"] == "START" and first["binding"] == binding and first["pid"] not in logs,
                "OLD_SCOPE_OR_REPEATED_A_IDENTITY")
        logs[first["pid"]] = (path, events)
    phases, original_progress = [], []
    for number in range(1, 6):
        tag = f"{NATIVE}_segment{number:03}"
        phase = LANE / "native" / tag
        launch_path, wait_path = phase / "compute.launch.json", phase / "compute.exit.json"
        launch, wait = ro.read(launch_path), ro.read(wait_path)
        pid = wait["pid"]
        path, events = logs.pop(pid)
        actual_offsets = [r["offset"] for r in events if r["event"] == "BLOCK_COMMITTED"]
        ro.need(launch["pid"] == pid and launch["identity"] == wait["identity"]
                and launch["argv"][-3:] == [str(LANE / "recover.py"), "compute", tag]
                and launch["rss_cap"] == 1 << 30 and wait["source"] == "OWN_SUBPROCESS_WAIT"
                and wait["native_exit"] == int(number == 5)
                and actual_offsets == kept[(number - 1) * 12:number * 12], "OLD_A_REAL_WAIT_OR_OFFSETS_DRIFT")
        ro.need(all(r["native"] == NATIVE and r["keys"] == 4 * COMPONENTS
                    for r in events if r["event"] == "BLOCK_COMMITTED")
                and [r["member"] for r in events if r["event"] == "BEFORE_OPEN"] == (parts if number == 1 else []),
                "OLD_A_COMMIT_KEYS_OR_ORIGINAL_PREPARED_READ_LEDGER")
        result_path = LANE / "segments" / (tag + ".json")
        report = {"pid": pid, "exit": wait["native_exit"], "offsets": actual_offsets,
                  "launch": ro.pin(launch_path), "actual_wait": ro.pin(wait_path), "producer_run": ro.pin(path)}
        original_progress.extend(actual_offsets)
        if number <= 4:
            result = ro.read(result_path)
            expected = {"complete": False, "published": 12,
                        "keys": len(original_progress) * 4 * COMPONENTS, "opens": parts if number == 1 else []}
            ro.need(result["pid"] == pid and result["native"] == NATIVE and result["result"] == expected,
                    "OLD_A_SUCCESS_IS_ONLY_PARTIAL")
            report["original_segment_receipt"] = ro.pin(result_path)
        else:
            ro.need(not result_path.exists(), "FAILED_OLD_A_MUST_NOT_HAVE_SUCCESS_RECEIPT")
            report["stderr"] = ro.pin(phase / "compute.log")
        phases.append(report)
    ro.need(not logs and original_progress == kept
            and not (LANE / "native" / str(NATIVE) / "check.exit.json").exists(), "OLD_A_B_CUSTODY_DRIFT")
    return phases


def preview():
    official = ro.FACTOR / "技术265进度统计/技术265进度_当前.json"
    progress = ro.read(official)
    ro.need(all(not any(str(r["year"]) == YEAR and r["native"] == NATIVE for r in progress[field])
                for field in ("computed_rows", "accepted_rows", "zero_sample_rows")), "ALREADY_RECORDED")
    scope_file, target_file = OWNER / "SCOPE_READY.json", OWNER / "TARGETS.json"
    scope = ro.read(scope_file)
    all_targets = ro.read(target_file)
    days = all_targets["targets"][str(NATIVE)]
    catalogue = ro.GOAL / "technical_full_history_scope_v1" / f"{YEAR}.json"
    frozen, = (r for r in ro.read(catalogue)["jobs"] if r["native"] == NATIVE)
    queue_file = LANE / "QUEUE.json"
    queue, = (r for r in ro.read(queue_file)["jobs"] if r["native"] == NATIVE)
    lane_release = ro.read(LANE / "RELEASE.json")
    ro.need(all(ro.pin(Path(ref["path"])) == ref for ref in lane_release["pins"]), "ORIGINAL_LANE_RELEASE_DRIFT")
    ro.need((scope["year"], scope["bucket"], scope["definitions"], scope["components"]) == (YEAR, 44, 265, COMPONENTS)
            and scope["full_scope_unchanged"] and len(days) == 252 and days == sorted(set(days))
            and frozen["observation_dates_sha256"] == ro.digest(days)
            and frozen["component_keys"] == 79632 and queue == {"native": NATIVE, "dates": 252, "keys": 79632},
            "ORIGINAL_2011_FROZEN_GRID_OR_QUEUE_DRIFT")

    origin = ro.module(OWNER / "adapter.py", "_original_2011_bucket44_adapter")
    annual, entry, _, base, request, _, oracle, targets = origin.basis(NATIVE)
    ro.need(targets == {NATIVE: days} and request["target_sha256"] == ro.digest({str(NATIVE): days})
            and request["parts"] == scope["parts"] and request["native_index"] == scope["native_index"]
            and request["calendar"] == scope["calendar"] and request["input_complete"] in scope["input_controls"]
            and not request["efficacy_authorized"], "ORIGINAL_ADAPTER_CHANGED_FROZEN_INPUTS")
    expected = [r for r in oracle["expected_rows"] + oracle["stc_expected_rows"]
                if r["key"][1] == f"SHARADAR:{NATIVE}" and r["key"][0] in days]
    ro.need(not expected and oracle["before_production"], "FROZEN_INDEPENDENT_SAMPLE_DRIFT")
    in_ledger = ro.read(OWNER / "read_ledger.json")
    historical_parts = [{key: r[key] for key in ("path", "bytes", "sha256")} for r in in_ledger["events"]
                        if r["role"] == "prepared_quote_part" and r["opens"] == 1]
    ro.need(historical_parts == request["parts"] and in_ledger["quote_container_opens"] == len(request["parts"]) == 10
            and in_ledger["raw_archive_opens"] == in_ledger["producer_output_opens"] == 0
            and scope["prepared_bytes"] == sum(r["bytes"] for r in request["parts"]),
            "ORIGINAL_PREPARED_INDEPENDENT_READ_CUSTODY")

    binding = {"format": "NATIVE_SHARED_COMPACT_V1", "mode": "prepared_real", "scope": [NATIVE], "chunk_days": 4,
               "input": request["input_manifest_sha256"], "schedule": request["target_sha256"]}
    frame_manifest = ro.read(BODIES / "window_manifest.json")
    boundary = ro.read(BODIES / "BOUNDARY.json")["boundary"]
    ro.need(ro.read(OUT / "SCOPE.json") == binding and frame_manifest["binding"] ==
            (binding | {"native": NATIVE, "end": days[-1]})
            and [(r["native"], r["rows"]) for r in frame_manifest["natives"]] == [(NATIVE, 3524)]
            and (boundary["native_id"], boundary["namespace"], boundary["origin"], boundary["coverage_start"],
                 boundary["coverage_end"], boundary["qualification_target_sha256"], boundary["input_complete_sha256"],
                 boundary["native_index_sha256"]) == (NATIVE, 1, "REAL", "1997-12-31", days[-1], binding["schedule"],
                                                       request["input_complete"]["sha256"], request["native_index"]["sha256"]),
            "ORIGINAL_OWNED_SOURCE_FRAME_AND_BOUNDARY")
    body_metadata = [ro.stat_only(BODIES / "window.parquet", frame_manifest["parquet"]["bytes"])]
    all_offsets, kept = list(range(248, -1, -4)), list(range(248, 27, -4))
    ro.need(set(PRODUCT.glob("block_*")) == {PRODUCT / f"block_{o:03}" for o in kept}
            and not list(PRODUCT.glob(".*pending*"))
            and not any(p.exists() for p in (OUT / "READY.json", PRODUCT / "READY.json", OWNER / f"CHECK_{NATIVE}.json")),
            "PARTIAL_SCOPE_ALREADY_COMPLETE_OR_METADATA_REPLACED")
    commits, all_kept_days, old_states = [], [], Counter()
    first_window = ro.read(PRODUCT / f"block_{kept[0]:03}/COMMIT.json")["window"]
    ro.need(Path(first_window["path"]) == PRODUCT / "coordinate_window.parquet", "COORDINATE_WINDOW_NOT_OWNED")
    body_metadata.append(ro.stat_only(Path(first_window["path"]), first_window["bytes"]))
    table_names = {"clock", "contract", "envelope", "evidence_refs", "facts", "path_refs", "shared"}
    for off in kept:
        folder = PRODUCT / f"block_{off:03}"
        path = folder / "COMMIT.json"
        block = ro.read(path)
        d = days[off:off + 4]
        ro.need(block["binding"] == binding and block["native"] == NATIVE and block["dates"] == d
                and block["keys"] == len(d) * COMPONENTS and block["window"] == first_window
                and sum(block["states"].values()) == block["keys"] and set(block["tables"]) == table_names,
                "ORIGINAL_BLOCK_DRIFT:" + str(path))
        for ref in block["tables"].values():
            owned = Path(ref["path"])
            ro.need(owned.parent == folder and owned.resolve() == owned, "BODY_NOT_OWNED_BY_BLOCK")
            body_metadata.append(ro.stat_only(owned, ref["bytes"]))
        commits.append(ro.pin(path))
        all_kept_days.extend(d)
        old_states.update(block["states"])
    missing = all_offsets[len(kept):]
    missing_days = sorted(d for off in missing for d in days[off:off + 4])
    ro.need(len(all_kept_days) == len(set(all_kept_days)) == 224 and len(missing_days) == len(set(missing_days)) == 28
            and not set(all_kept_days) & set(missing_days) and sorted(all_kept_days + missing_days) == days,
            "ORIGINAL_BLOCK_PREFIX_OVERLAP_OR_GAP")
    phases = old_runs(binding, kept, request["parts"])
    last_log = Path(phases[-1]["stderr"]["path"])
    supervisor = LANE / "supervisor.log"
    ro.need("('198252_segment005', 'compute', 'native phase failed')" in supervisor.read_text(),
            "OLD_QUEUE_FAILURE_DID_NOT_PROPAGATE")
    return {
        "status": "READ_ONLY_COLD_RESUME_AVAILABLE_PENDING_NEW_MANAGED_A_AND_ORIGINAL_B",
        "scope": request["task_id"], "year": YEAR, "security_id": f"SHARADAR:{NATIVE}", "native": NATIVE,
        "original_owner": str(OWNER), "original_lane": str(LANE), "scope_metadata": ro.pin(scope_file),
        "frozen_catalogue": ro.pin(catalogue), "frozen_targets": ro.pin(target_file), "frozen_queue": ro.pin(queue_file),
        "current_progress": ro.pin(official), "progress_as_of": progress["at"],
        "old_releases": [ro.pin(OWNER / "PRODUCTION_RELEASE.json"), ro.pin(LANE / "RELEASE.json")],
        "old_actual_a": phases, "old_queue_launch": ro.pin(LANE / "LAUNCH.json"),
        "old_queue_stderr": ro.pin(supervisor), "old_original_b_exists": False,
        "recovery": operator_probe(last_log, base, request), "retained_binding": binding,
        "calendar_days": len(days), "calendar_bounds": [days[0], days[-1]], "components": COMPONENTS,
        "complete_keys": len(days) * COMPONENTS, "old_offsets": kept, "old_days": len(all_kept_days),
        "old_committed_keys": len(all_kept_days) * COMPONENTS, "old_commit_state_counts": dict(old_states),
        "missing_offsets": missing, "missing_dates": missing_days, "old_new_date_overlap": 0,
        "unexplained_frozen_date_gaps": 0, "missing_keys": len(missing_days) * COMPONENTS,
        "retained_frame_controls": [ro.pin(OUT / "SCOPE.json"), ro.pin(BODIES / "window_manifest.json"),
                                    ro.pin(BODIES / "BOUNDARY.json")],
        "historical_owned_bodies_stat_only": body_metadata, "old_commit_metadata": commits,
        "retained_frame_origin_and_bounds": [boundary["origin"], boundary["coverage_start"], boundary["coverage_end"]],
        "input_completion": request["input_complete"], "native_index": request["native_index"],
        "authorized_basis_historical_ledger": ro.pin(OWNER / "read_ledger.json"),
        "authoritative_parts_no_reopen": request["parts"], "historical_A1_D74_opens": len(request["parts"]),
        "historical_A2_through_A5_D74_opens": 0, "market_or_prepared_body_reads_this_probe": 0,
        "a_b_adapter": ro.pin(OWNER / "adapter.py"), "annual_entry": ro.pin(Path(annual.__file__)),
        "original_B_entry": ro.pin(Path(entry.__file__)), "original_B_sample_set": ro.pin(OWNER / "EXPECTED_READY.json"),
        "original_B_fixed_numeric_samples": len(expected), "support_sha": ro.pin(SUPPORT),
        "limits": {k: request[k] for k in ("threads", "rss_cap", "output_cap", "disk_reserve")},
        "production_lock_opened": False, "production_dispatched": False,
        "strict_real_historical_availability_proven": False, "formal_credit": 0, "efficacy_authorized": False,
    }


if __name__ == "__main__":
    try:
        print(json.dumps(preview(), ensure_ascii=False, indent=2, sort_keys=True))
    except (ValueError, OSError, AssertionError, KeyError, IndexError) as exc:
        print(f"READ_ONLY_PREVIEW_FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(75)
