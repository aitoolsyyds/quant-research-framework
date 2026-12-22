"""Read the frozen 02 component map, official ledgers and next Cross26 original boundary."""

from collections import Counter
from datetime import datetime
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import sys
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
LANES = HERE.parents[1]
FACTOR = ROOT / "因子研究与量化选股"
BOOKS = FACTOR / "中控/新中控接手_2026-12-01"
HISTORY = FACTOR / "V1.2全量验收"
MAP = LANES.parent / "2026-12-05"
TECH = FACTOR / "技术265进度统计/技术265进度_当前.json"
PROGRESS = BOOKS / "阶段进度百分比_当前.json"
EVENTS = BOOKS / "验收记录.jsonl"
INDEX = BOOKS / "自动财报162阶段验收索引_v1.json"
MONTH_EVENT = "MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2"
DAY_EVENT = "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"
FISCAL_EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
CROSS_EVENT = "OTHER39_CROSS26_REAL_BUCKETYEAR_PROGRAM_STATE_ACCEPTED_V1"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_only(event, args):
    if event in {"fcntl.flock", "fcntl.lockf"} or event.startswith("socket."):
        raise PermissionError("No holds, external tools or network in this audit")
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0]))
        if path.suffix == ".lock":
            raise PermissionError("Do not open any lock file")
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            if not path.resolve().is_relative_to(HERE):
                raise PermissionError("Write is limited to this candidate directory")


def data(path, ref=None):
    if ref is not None:
        require(path.resolve() == path == Path(ref["path"]), "Reference path drift")
    raw = path.read_bytes()
    found = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    if ref is not None:
        require(found == ref, f"Reference digest drift: {path}")
    return raw, found


def document(path, ref=None):
    blob, pin = data(path, ref)
    return json.loads(blob), pin


def read_ref(ref):
    return document(Path(ref["path"]), ref)[0]


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def checked_slots(entries, name):
    matching = [r for r in entries if r.get("event") == name]
    ids = [r["slots"][0] for r in matching]
    require(all(len(r["slots"]) == 1 and r["effects"] is False for r in matching)
            and len(ids) == len(set(ids)), f"Duplicate or wrong-scope official rows: {name}")
    return matching


def official_axes(progress, index, event_log):
    rows = [json.loads(line) for line in event_log.splitlines()]
    monthly = progress["MONTH61_formal_axis_current"]
    daily = progress["OTHER39_daily6_formal_axis_current"]
    fiscal = progress["FISCAL162_formal_axis_current"]
    cross = progress["OTHER39_cross26_formal_state_axis_current"]
    month_rows, day_rows, cross_rows = [checked_slots(rows, e) for e in (MONTH_EVENT, DAY_EVENT, CROSS_EVENT)]
    # The original annual writer carries 229 lots and 6,713,721 keys before annual V2 events.
    archive_source = FACTOR / "本地自动流水线_2026-12-03/validation/month61_five_archive_posting_v1/post.py"
    original_month = load(archive_source, "_frozen_audit_month_archive")
    base_count, base_keys = original_month.NEW
    month_total = base_keys + sum(r["evidence"]["formal_keys"] for r in month_rows)
    require((base_count + len(month_rows), month_total) == (monthly["accepted_bucket_years"], monthly["accepted_keys"])
            and all(r["slots"] == [r["evidence"]["scope"]] for r in month_rows)
            and sum(r["event"] == original_month.EVENT for r in rows if r.get("event")) == 1,
            "MONTH61 original event reconstruction drift")
    require((len(day_rows), sum(r["keys"] for r in day_rows)) == (daily["accepted_bucket_years"], daily["accepted_keys"])
            and all(r["slots"] == [r["task_id"]] for r in day_rows), "DAILY6 formal event reconstruction drift")
    require((len(cross_rows), sum(r["keys"] for r in cross_rows), sum(r["samples"] for r in cross_rows),
             sum(r["finite_arithmetic_samples"] for r in cross_rows)) ==
            (cross["accepted_bucket_years"], cross["accepted_keys"], cross["prespecified_state_cases"],
             cross["finite_arithmetic_sample_cases"])
            and set(cross["accepted_scopes"]) == {r["task_id"] for r in cross_rows}
            and Counter({s: sum(r["states"].get(s, 0) for r in cross_rows) for s in cross["states"]}) == cross["states"],
            "Cross26 state ledger reconstruction drift")
    fiscal_rows = [r for r in rows if r.get("event") == FISCAL_EVENT]
    by_pair = {r["task_id"]: r for r in fiscal_rows}
    pairs = index["pairs"]
    periods = [month for pair in pairs.values() for month in pair["months"]]
    require(len(by_pair) == len(fiscal_rows) == len(pairs) and set(by_pair) == set(pairs)
            and all(row["periods"] == list(pairs[key]["months"]) and row["added_keys"] == pairs[key]["structure_keys"]
                    for key, row in by_pair.items())
            and len(periods) == len(set(periods)) and not set(periods) & set(index["baseline_periods"])
            and set(periods) | set(index["baseline_periods"]) == set(fiscal["accepted_periods"])
            and index["baseline_keys"] + sum(p["structure_keys"] for p in pairs.values()) == fiscal["accepted_keys"]
            == fiscal_rows[-1]["accepted_keys"], "Fiscal162 index and event reconstruction drift")
    result = {
        "month": {"event_count": len(month_rows), "original_baseline": [base_count, base_keys],
                  "baseline_program": data(archive_source)[1], "last_event": month_rows[-1]},
        "daily6": {"event_count": len(day_rows), "last_event": day_rows[-1]},
        "fiscal": {"event_count": len(fiscal_rows), "original_baseline": [len(index["baseline_periods"]), index["baseline_keys"]],
                   "last_event": fiscal_rows[-1]},
        "cross26": {"event_count": len(cross_rows), "last_event": cross_rows[-1]},
    }
    for name in ("daily6", "cross26"):
        event = result[name]["last_event"]
        candidate = read_ref(event["evidence"])
        identity = candidate.get("task_id", candidate.get("task"))
        if identity is None and name == "cross26":
            require(candidate["states"] == event["states"]
                    and candidate["prespecified_state_samples"] == event["samples"]
                    and candidate["finite_arithmetic_sample_cases"] == event["finite_arithmetic_samples"],
                    "Latest native cross26 acceptance details drift")
            identity = candidate["scope"]
        require(candidate["keys"] == event["keys"] and identity == event["task_id"],
                f"Latest native {name} anchor drift")
    read_ref(month_rows[-1]["evidence"]["acceptance"])
    return result, rows


def direct_receipts(current, progress):
    axes = current["axis_details"]
    result = {}
    for axis in ("price188", "price77", "history2", "momrev", "momvol", "firmagemom", "firmage", "beta"):
        old = axes[axis]["axis_metrics"]
        fresh = progress[axes[axis]["official_field"]]
        ref = fresh.get("receipt") or (fresh.get("accepted_task") or {}).get("evidence") or old.get("receipt")
        source = Path(ref["path"] if isinstance(ref, dict) else ref)
        receipt, pin = document(source, ref if isinstance(ref, dict) else None)
        count = receipt.get("combined_with_C94_single_endpoint_keys", receipt["keys"])
        check = fresh["accepted_keys"]
        if axis == "price77":
            recent = fresh["latest_receipts"][-1]
            recent_path = Path(recent["path"] if isinstance(recent, dict) else recent)
            root, latest = document(recent_path, recent if isinstance(recent, dict) and "sha256" in recent else None)
            require(count == 4280 and check >= count and fresh["planned_keys"] == fresh["planned_natives"] * 107
                    and fresh["accepted_keys"] == fresh["accepted_natives"] * 107,
                    "PRICE77 accepted seed endpoint size drift")
            result[axis] = {"receipt": pin, "initial_bucket_keys": count,
                            "latest_endpoint_receipt": latest, "latest_endpoint_receipt_status": root.get("status")}
        else:
            require(count == check, f"{axis} direct native receipt differs from live formal value")
            result[axis] = {"receipt": pin, "keys": count, "status": receipt["status"]}
    chnr = progress["OTHER39_daily6_CHNR_delta_formal_axis_current"]
    require(chnr["accepted_keys"] == chnr["planned_keys"] == chnr["scoring_dates"] * chnr["output_components"]
            and chnr["base_axis_unmodified"] is True, "CHNR isolated delta drift")
    result["daily6_CHNR_overlay"] = {"axis": chnr, "base_axis_combined": False}
    return result


def technical(progress, events):
    report, ref = document(TECH)
    summary = {k: report[k] for k in ("at", "observation_start", "observation_end", "denominator",
               "calculation_complete", "structure_and_contract_check_passed", "structure_only_zero_numeric_samples",
               "acceptance_with_numeric_samples", "current_edition_with_passed_numeric_coverage", "numeric_sample_total",
               "independent_std5_versioned_sample_total", "verified_selected_supplement_comparisons", "partial_security_years",
               "partial_full316_committed_keys_lower_bound", "verified_selected_supplements",
               "independent_supplement_issues", "payload_reads", "formula_calls")}
    def by_native_year(rows):
        result = {(row["native"], row["year"]): row for row in rows}
        require(len(result) == len(rows), "Duplicate technical security-year")
        return result
    computed = by_native_year(report["computed_rows"])
    zero = by_native_year(report["zero_sample_rows"])
    numeric = by_native_year(report["accepted_rows"])
    checked = zero | numeric
    den = report["denominator"]
    qualifier = progress["PRICE265_daily_qualification_current"]
    require(den["keys"] == qualifier["exact_component_keys_accepted_years"] == 3243359220
            and qualifier["factor_values_computed_by_this_step"] == 0 and den["components"] == 316
            and not set(zero) & set(numeric) and set(checked) <= set(computed)
            and all(row["keys"] == computed[k]["keys"] for k, row in checked.items())
            and sum(row["samples"] for row in numeric.values()) == report["numeric_sample_total"],
            "Technical current original counts drift")
    for scope, metric in ((computed, "calculation_complete"), (checked, "structure_and_contract_check_passed"),
                          (zero, "structure_only_zero_numeric_samples"), (numeric, "acceptance_with_numeric_samples")):
        require((len(scope), sum(r["keys"] for r in scope.values()))
                == (report[metric]["security_years"], report[metric]["keys"]), f"Technical metric drift: {metric}")
    supplements = report["verified_selected_supplements"]
    require(sum(r["comparisons"] for r in supplements) == report["verified_selected_supplement_comparisons"]
            and len(supplements) == len(by_native_year(supplements)), "Technical supplementary samples total drift")
    for row in supplements:
        supplement = read_ref(row["summary"])
        require(supplement["target_comparisons"] == row["comparisons"] and not supplement["failures"]
                and supplement["formal_credit_delta"] == 0 and (row["native"], row["year"]) in checked,
                "Technical supplemental comparison drift")
    book = progress.get("PRICE265_formal_axis_current", {})
    formal_buckets = checked_slots(events, "PRICE265_COMPLETE_BUCKETYEAR_ACCEPTED_V1")
    require((len(formal_buckets), sum(r["keys"] for r in formal_buckets))
            == (book.get("accepted_bucket_years", 0), book.get("accepted_keys", 0)), "Technical formal bucket-year drift")
    edition = progress["PRICE265_security_year_acceptance_v1"]
    posted = [r for r in events if r.get("event") == "PRICE265_SECURITY_YEAR_SUPPLEMENTAL_ACCEPTED_V1"]
    require(len(posted) == edition["native_years"] and
            {r["security_year"]: r["record"] for r in posted} == edition["accepted_security_years"]
            and sum(r["keys"] for r in edition["accepted_security_years"].values()) == edition["registry_keys"]
            and sum(r["direct_std_samples"] for r in edition["accepted_security_years"].values())
            == edition["independently_verified_std5_samples"] == report["independent_std5_versioned_sample_total"],
            "Technical formal security-year amendment drift")
    edition_scopes = set()
    for scope in edition["accepted_security_years"]:
        native, year = scope.split(":", 1)[1].split("/")
        edition_scopes.add((int(native), year))
    require(edition_scopes <= set(checked), "Formal amendment lacks original checked security-year")
    current_numeric = numeric | {k: zero[k] for k in zero.keys() & edition_scopes}
    require((len(current_numeric), sum(r["keys"] for r in current_numeric.values())) ==
            (report["current_edition_with_passed_numeric_coverage"]["security_years"],
             report["current_edition_with_passed_numeric_coverage"]["keys"]),
            "Technical formal amendment was double counted or not applied")
    return summary | {"report": ref, "formal_whole_bucket_years": len(formal_buckets),
                      "formal_whole_bucket_keys": sum(r["keys"] for r in formal_buckets),
                      "formal_security_year_revision": edition,
                      "uncomputed_keys": den["keys"] - report["calculation_complete"]["keys"],
                      "unchecked_keys": den["keys"] - report["structure_and_contract_check_passed"]["keys"],
                      "payload_or_formula_rechecked_in_this_audit": False}


def next_cross(formal):
    wave = LANES / "cross26/wave14"
    sys.path.insert(0, str(wave))
    try:
        import close_after_cross as close
    finally:
        sys.path.remove(str(wave))
    board, adapter = close.board, close.board.frozen
    prior = adapter.prior
    identity, wait, wait_ref, result_ref = close.read_success(wave, board.TASK, board.KEYS, board.SAMPLES)
    release, release_ref = document(close.RELEASE)
    require(release["native_parent_wait"] == wait_ref and release["verification"] == result_ref
            and all(release[k] == v for k, v in identity.items())
            and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and release["acquired"] is release["closed"] is True
            and board.previous.clock(wait["at"]) <= board.previous.clock(release["acquired_at"])
            <= board.previous.clock(release["closed_at"]), "Cross26 prefix is not closed under original inode")
    result = read_ref(result_ref)
    frozen, qref = document(adapter.reader.metadata.QUEUE)
    finished = read_ref(result["queue"])
    n = len(finished["jobs"])
    require(n == 10 and all(item[0]["id"] == item[1]["id"] for item in zip(frozen["jobs"][:n], finished["jobs"], strict=True))
            and frozen["scope"] == finished["scope"] and frozen["scope"] not in formal["accepted_scopes"],
            "Frozen Cross26 continuation prefix differs")
    job = frozen["jobs"][n]
    require(job["id"] == "160_168" and job["offsets"] == [160, 168], "Unexpected original next slot")
    plan = read_ref(job["plan"])
    request, gold, capsule = prior.context(plan)
    argv = prior.segment_invocation(plan, job["plan"])
    keys, samples = adapter.frozen_grid(plan, request, gold)
    history = adapter.reader.history(frozen)
    old = next(item for item in history["remaining_jobs"] if item["segment"] == job["id"])
    target_names = {f"{kind}{i:03}.{ext}.gz" for i in job["offsets"] for kind, ext in
                    (("part", "jsonl"), ("ranks", "json"))}
    suspect = [p for p in history["unbound_2016_candidate_names"] if Path(p).name in target_names]
    require(not suspect and not any(old[k] for k in ("bound_historical_members", "exact_native_historical",
                                                     "validated_completion_present", "committed_marker_present",
                                                     "original_archive_output_present")),
            "Possible preexisting next-owner evidence requires review")
    previous_dates = {d for row in frozen["jobs"][:n] for d in read_ref(row["plan"])["selected_endpoint_dates"]}
    dates = plan["selected_endpoint_dates"]
    require(not previous_dates.intersection(dates) and len(keys) == job["expected_keys"] == 16640
            and len(samples) == job["sample_count"] == 14 and len(plan["source_pins"]) == 204,
            "Cross26 next target, sample counts or overlap drift")
    return {"status": "ORIGINAL_PRECHECK_READ_ONLY_PASSED_PENDING_CURRENT_CONTROLLER_HANDOFF",
            "candidate": f"{frozen['scope']}.segment.{job['id']}", "original_queue": qref, "original_plan": job["plan"],
            "original_native_argv_reference_only": argv, "frozen_source_pins_verified": len(plan["source_pins"]),
            "actual_prior_result": result_ref, "actual_prior_parent_wait": wait_ref, "actual_prior_same_inode_release": release_ref,
            "finished_prefix_segments": n, "finished_prefix_keys": result["isolated_combined_keys"],
            "finished_prefix_state_samples": result["isolated_combined_state_samples"],
            "remaining_segments_before_this_batch": len(frozen["jobs"]) - n, "candidate_dates": dates, "candidate_keys": len(keys),
            "candidate_state_samples": len(samples), "candidate_finite_numeric_samples": 0, "historical_owner_scan": old,
            "source_clock_readback": {k: capsule.get(k) for k in ("actual_published_at", "actual_available_at",
                                                                  "actual_received_at")},
            "confirmed_actual_publication_and_receipt_clock": all(capsule.get(k) is not None for k in
                                                                   ("actual_published_at", "actual_available_at",
                                                                    "actual_received_at")),
            "formal_credit_increment": 0, "production_started": False}


def audit():
    progress, progress_ref = document(PROGRESS)
    index, index_ref = document(INDEX)
    events, events_ref = data(EVENTS)
    stale, stale_ref = document(HISTORY / "historical_scope_current.json")
    fresh = load(HISTORY / "reconcile_historical_scope.py", "_frozen_scope_reconcile").reconcile()
    require(fresh["definitions"] == 527 and fresh["components"] == 578
            and fresh["components_and_closing_evidence"] == stale["components_and_closing_evidence"],
            "Frozen definitions, components or routes drift")
    require(fresh["sources"]["official_progress"]["sha256"] == progress_ref["sha256"],
            "Separate progress reads had different values")
    official, log = official_axes(progress, index, events)
    receipts = direct_receipts(fresh, progress)
    tech = technical(progress, log)
    cross = next_cross(progress["OTHER39_cross26_formal_state_axis_current"])
    for ref in (progress_ref, index_ref, events_ref):
        data(Path(ref["path"]), ref)
    remote, remote_ref = document(MAP / "remote_tasks.json")
    spec, spec_ref = document(MAP / "制作规格/148项功能规格与原生任务映射.json")
    tasks = {row["key"]: row["task_id"] for row in remote}
    native = {row["key"]: row["task_id"] for row in spec}
    closure = {row["axis"]: row["closing_evidence"] for row in fresh["components_and_closing_evidence"]}
    for key, row in fresh["axis_details"].items():
        row["axis_closing_evidence"] = closure[key]
        row["prior_mapping_accepted_keys"] = stale["axis_details"][key]["axis_metrics"]["accepted_keys"]
    route_keys = ("02:F03-01", "02:F03-02", "02:F03-03", "02:F03-05")
    require(all(native[k] == tasks[k] for k in route_keys), "ClickUp stable map differs from full spec")
    return fresh | {"audit_status": "FROZEN_INVENTORY_AND_AVAILABLE_OFFICIAL_AXES_RECONCILED",
                    "prior_mapping": {"at": stale["checked_at"], "file": stale_ref},
                    "canonical_books": [progress_ref, index_ref, events_ref], "official_event_readback": official,
                    "direct_source_receipts": receipts, "technical_full_history": tech, "next_batch_read_only": cross,
                    "clickup_local_routes": {"root": tasks["02"], "task_keys": {k: native[k] for k in route_keys},
                                             "sources": [remote_ref, spec_ref]},
                    "full_frozen_factor_history_proven": False, "strict_historical_pit_proven": False,
                    "production_lock_opened": False, "production_started": False, "formal_written": False,
                    "clickup_written": False}


if __name__ == "__main__":
    sys.addaudithook(read_only)
    result = audit()
    result["observed_at"] = datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()
    print(json.dumps(result, indent=2, ensure_ascii=False))
