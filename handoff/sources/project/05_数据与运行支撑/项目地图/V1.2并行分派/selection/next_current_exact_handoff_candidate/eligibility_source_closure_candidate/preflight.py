"""Verify read-only month-end eligibility source coverage against original 02 and 05."""
from argparse import ArgumentParser
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
SEL = HERE.parents[1]
LANES = SEL.parent
PROJECT = HERE.parents[5]
OS = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
DATA = PROJECT / "因子研究与量化选股/研究数据"
RESEARCH = PROJECT / "因子研究与量化选股/研究推进_2026-12-01"
FREE = DATA / "纳斯达克免费数据获取_2026-11-30"
VENDOR = DATA / "Sharadar全历史_2026-12-01"
B = RESEARCH / "B_数据适配/adapter.py"
BASELINE_05 = LANES / "research/wave29/moderator_canonical_intake/CANONICAL_05_PERSISTED.json"
XNAS_YEAR_END_SCHEDULE = {
    "year_end_close_utc": "2026-12-31T21:00:00Z",
    "first_session": "2027-01-04",
    "calendar_url": "https://www.nasdaq.com/docs/2027-trading-calendar#page=1",
    "core_hours_url": "https://www.nasdaq.com/market-activity/stock-market-holiday-schedule",
}
COVERAGE_DIMENSIONS = {"permanent_security_id", "listing_transfer_delisting", "common_stock_class",
                       "sic_and_reit_exclusion", "unit_and_lifecycle_exceptions"}
sys.path[:0] = [str(SEL / "wave27"), str(OS)]
import prospective as target
from domains.data_support import close_batches as close05
from domains.user_config import managed_close

NATIVE = target.native_module()


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, allow_nan=False, indent=2) + "\n")


def ref(path):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": NATIVE.file_sha(path)}


def stamp(value):
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def schedule(period, sessions):
    session, cutoff, _ = target.shape_month(sessions, period)
    following = next(((day, stamp(open_at)) for day, open_at, _ in sessions if day > session), None)
    official = None
    if period == "202612" and following is None:
        require(stamp(cutoff) == XNAS_YEAR_END_SCHEDULE["year_end_close_utc"],
                "XNAS_YEAR_END_SCHEDULE_CUTOFF_MISMATCH")
        first_session = XNAS_YEAR_END_SCHEDULE["first_session"]
        next_open = datetime.fromisoformat(first_session + "T09:30:00").replace(tzinfo=ZoneInfo("America/New_York"))
        official = {
            "next_session": first_session, "next_open_utc": stamp(next_open),
            "basis": "official_scheduled_xnas_core_session",
            "future_actual_open_observed": False,
            "calendar_url": XNAS_YEAR_END_SCHEDULE["calendar_url"],
            "core_hours_url": XNAS_YEAR_END_SCHEDULE["core_hours_url"],
        }
    origin = managed_close.registry()["calendar"]
    active_05 = managed_close.sessions(origin)
    active_05_end = max(active_05)
    authority = managed_close.reference(origin["authority"])
    market_close_05 = active_05.get(session)
    if market_close_05 is not None:
        require(target.clock(market_close_05) == cutoff, "05_AND_02_MARKET_CLOCKS_DIFFER")
    return {
        "period": period, "xnas_cutoff_session": session, "xnas_cutoff_utc": stamp(cutoff),
        "original_xnas_calendar_last_session": sessions[-1][0],
        "original_xnas_next_session": following[0] if following else None,
        "original_xnas_next_open_utc": following[1] if following else None,
        "official_xnas_year_end_schedule": official,
        "canonical_05_cash_cores": {"first": min(active_05), "last": active_05_end,
                                 "cutoff_close": market_close_05, "authority": origin,
                                 "next_boundary_anchor": authority["next_session"]},
    }


def archive_projection(name, row, basis):
    return {"logical_source": name, "origin_version_clock": row.get("acceptance_at_utc") or
            row.get("head_headers", {}).get("Last-Modified"),
            "project_received_at": row.get("downloaded_at_utc"), "raw_source_sha256": row.get("sha256"),
            "body_bytes": row.get("bytes"), "covered_use": basis}


def source_inventory():
    inventory = {}
    fromfiles = {
        "identity_source": "Issuer single-class historical evidence.",
        "terminal": "Eight case-specific cash and equity terminals from 2019–2024.",
        "bulk": "SEC issuer submissions and companyfacts, without a complete exchange membership ledger.",
        "form25": "Form 25 index and downloaded documents cover removal filings by issuer and class text.",
        "fsds": "Quarterly SEC financial statement archive. Historic SIC source, no live class/venue delta.",
    }
    for name, role in fromfiles.items():
        manifest = FREE / f"{name}_manifest.jsonl"
        with manifest.open() as stream:
            rows = [json.loads(line) for line in stream]
        downloaded = [row for row in rows if row["status"] == "downloaded" and row.get("downloaded_at_utc")]
        item = {
            "manifest": ref(manifest), "attempts": len(rows), "terminal_states": dict(Counter(r["status"] for r in rows)),
            "last_project_receipt": max((r["downloaded_at_utc"] for r in downloaded), key=NATIVE.instant),
            "scope": role, "coverage_at_20261130_close": None,
        }
        if name == "form25":
            item.update({
                "confirmed_security_identity_states": dict(Counter(r["security_identity_status"] for r in downloaded)),
                "last_SEC_acceptance": max((r["acceptance_at_utc"] for r in downloaded if r["acceptance_at_utc"]),
                                           key=NATIVE.instant),
                "downloaded_documents_with_1130_effective_delisting": sum(
                    r.get("effective_delisting_date") == "2026-11-30" for r in downloaded),
            })
        elif name == "fsds":
            last = max(downloaded, key=lambda row: NATIVE.instant(row["downloaded_at_utc"]))
            item["last_received_file"] = archive_projection(Path(last["path"]).name, last, role)
        else:
            item["actual_bytes"] = [archive_projection(Path(row["path"]).name, row, role) for row in downloaded]
        inventory[name] = item

    for name, extra in {
        "多源组合核查_2026-11-30": ("FINRA_daily_metadata.json", "FINRA archive documentation; no scoped 11/30 delta result."),
        "免费数据缺口攻关_第2轮": ("FINSABER_delisted_last100", "Bounded delisting diagnostic sample without exchange population."),
        "免费数据缺口攻关_第3轮": ("BBBY_Nasdaq_suspension_8K.html", "Issuer-specific historical halt evidence."),
    }.items():
        manifest = DATA / name / "request_manifest.json"
        rows = read(manifest)
        selected, = (row for row in rows if row.get("label", row.get("source")) == extra[0])
        inventory[name] = {
            "manifest": ref(manifest), "attempts": len(rows), "terminal_states": dict(Counter(r["status"] for r in rows)),
            "checked_alternate": selected.get("label", selected.get("source")), "source_bytes_sha256": selected.get("sha256"),
            "bytes": selected.get("bytes"), "source_terminal_state": selected["status"],
            "request_at": selected["attempted_at_utc"], "actual_project_receipt_clock_field": selected.get("downloaded_at_utc"),
            "scope": extra[1], "coverage_at_20261130_close": None,
        }

    manifest = VENDOR / "download_manifest.json"
    for name in ("events", "sp500"):
        row, = (row for row in read(manifest)["tables"] if row["table"] == name)
        audit_path = VENDOR / f"clean/{name}.audit.json"
        audit = read(audit_path)
        require(row["sha256"] == audit["source_sha256"], "VENDOR_RECEIPT_ORIGIN_MISMATCH")
        inventory[f"Sharadar_{name}"] = {
            "manifest": ref(manifest), "audit": ref(audit_path), "source_terminal_state": row["status"],
            "body_bytes": row["bytes"], "raw_source_sha256": row["sha256"], "project_received_at": row["completed_at"],
            "date_ranges": audit["date_ranges"], "source_primary_keys": audit["primary_keys"],
            "scope": "SEC filing events keyed by date and ticker." if name == "events"
            else "S&P 500 constituent events for that index.",
            "coverage_at_20261130_close": None,
        }

    f3 = DATA / "历史资格研究批次与归档边界_2026-11-30/F3_fixed_receipt.json"
    f4 = DATA / "首对实验数据阻断补证_2026-11-30/F4_fixed_receipt.json"
    inventory["prior_fixed_research"] = {
        "F3": ref(f3), "F4": ref(f4), "scope": "Bounded source intervals and source combinations per security.",
        "coverage_at_20261130_close": None,
    }
    return inventory


def historical(contract, sessions, period="202105"):
    path = Path(contract["inputs"]["eligibility"]["path"])
    source = NATIVE.checked_bytes(contract["inputs"]["eligibility"])
    columns = [
        "score_month", "permaticker", "security_id", "eligible", "eligibility_unknown",
        "eligibility_reason", "eligibility_asof_utc", "last_month_session",
        "last_trade_session_inclusive", "label_availability_filters_membership",
        "venue_has_paired_history_events", "venue_evidence_basis", "category_snapshot",
    ]
    frame = pq.read_table(BytesIO(source), columns=columns, filters=[("score_month", "=", int(period))]).to_pandas()
    spec = spec_from_file_location("b_original_eligibility", B)
    native_b = module_from_spec(spec)
    spec.loader.exec_module(native_b)
    clean = native_b.clean_membership(frame, path)
    session, cutoff, _ = target.shape_month(sessions, period)
    require(set(clean.last_month_session) == {session} and
            set(map(NATIVE.instant, clean.eligibility_asof_utc)) == {cutoff}, "HISTORICAL_FROZEN_WRONG_CUTOFF")
    accepted = clean.loc[clean.eligible]
    require(accepted.category_snapshot.str.contains("Common Stock", regex=False).all(), "HISTORICAL_WRONG_SECURITY_CLASS")
    securities = [{"security_id": row.security_id, "listing_mic": "XNAS", "identity_class": "common_stock",
                   "eligible": True, "eligibility_trace": row.venue_evidence_basis}
                  for row in accepted.itertuples()]
    projection = {"period": period, "session_date": session, "eligibility_as_of": stamp(cutoff),
                  "batch_complete": True, "securities": securities}
    ids = target.bound_ids(projection, period, session, cutoff, NATIVE)
    require(len(ids) == accepted.security_id.nunique(), "HISTORICAL_ORIGINAL_02_COUNT_DIFFERS")
    historical_manifest = read(path.parent.parent / "manifest.json")
    actual_archive = NATIVE.instant(historical_manifest["frozen_at_utc"])
    return {
        "status": "ORIGINAL_B_AND_02_HISTORICAL_COHORT_READ",
        "period": period, "fixed_cutoff": stamp(cutoff), "source_archive_frozen_at": stamp(actual_archive),
        "historical_project_received_at": None, "current_PIT_admission": False,
        "original_source": contract["inputs"]["eligibility"], "source_archive_receipt": ref(path.parent.parent / "manifest.json"),
        "historical_source_security_ids": len(clean), "complete_original_eligible_set": len(ids),
        "unknown": int(clean.eligibility_unknown.sum()),
        "explicitly_noneligible": int((~clean.eligible & ~clean.eligibility_unknown).sum()),
        "original_ID_set_sha256": NATIVE.digest("\n".join(sorted(ids)).encode()), "score_rows": 0,
        "original_B": ref(B), "original_02": ref(SEL / "wave27/prospective.py"),
    }


def call_05(argv, expected_exit):
    command = [sys.executable, "-B", "-m", "domains.data_support.close_batches", *argv]
    completed = subprocess.run(command, cwd=OS, capture_output=True, text=True, timeout=25, check=False)
    require(completed.returncode == expected_exit, f"05_NATIVE_UNEXPECTED_EXIT_{completed.returncode}")
    return json.loads(completed.stdout)


def valuation_negative(root):
    origin = read(BASELINE_05)
    original = OS / "local/data_support/quote_batches.sqlite3"
    private = root / "private_05"
    private.mkdir()
    with closing(sqlite3.connect(original.as_uri() + "?mode=ro", uri=True, timeout=5)) as current:
        with closing(sqlite3.connect(private / original.name, timeout=5)) as snapshot:
            current.backup(snapshot)
    batch = origin["batch"]
    registered_at = origin["durable_registered_at"]
    captured = close05.authority()["batches"][batch]["receipt"]
    require(captured["sha256"] == origin["receipt"], "CLOSE_05_BASELINE_RECEIPT_CHANGED")
    args = ["--batch-id", batch, "--as-of", registered_at]
    inspected = call_05(["inspect", *args], 0)
    reopened = call_05(["read-batch", "--state", str(private), *args], 0)
    require(inspected == reopened["proof"] and reopened["registered_at"] == registered_at,
            "CLOSE_05_REOPEN_PROOF_DIFFERS")
    proof = reopened["proof"]
    require(proof["valuation_basis"] == "split_normalized_daily_close", "WRONG_05_REPLAY_USE")
    actual = json.loads(close05.checked_ref(captured, "CLOSE_05_SOURCE_HASH_CHANGED"))
    before_receipt = stamp(target.clock(actual["response_received_at"]) - timedelta(microseconds=1))
    earlier = call_05(["inspect", "--batch-id", batch, "--as-of", before_receipt], 2)
    require(earlier["reason"] == "CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED", "05_RECEIPT_CLOCK_REJECTION_CHANGED")
    source = {"original_source_ref": captured, "proof_scope": proof["scope"],
              "actual_received_at": actual["response_received_at"],
              "registered_at": reopened["registered_at"], "session_dates": sorted({r["session_date"] for r in proof["rows"]}),
              "permanent_security_ids": sorted({r["security_id"] for r in proof["rows"]}),
              "original_05_use": proof["valuation_basis"], "original_05_inspect": "PASS", "original_05_reopen": "PASS",
              "original_05_before_actual_source_receipt": {"requested_at": before_receipt, **earlier}}
    try:
        verify_eligibility_receipt(proof, "202612", target.clock("2026-12-31T21:00:00Z"),
                                   target.clock(source["registered_at"]), None)
    except ValueError as exc:
        require(str(exc) == "ELIGIBILITY_SOURCE_WRONG_ROLE_OR_SCOPE", "05_VALUATION_REJECTION_CHANGED")
        source["eligibility_outcome"] = str(exc)
    else:
        raise ValueError("05_VALUATION_INCORRECTLY_ACCEPTED_AS_ELIGIBILITY")
    return source


def verify_eligibility_receipt(receipt, period, cutoff, decision, data_sha):
    require(receipt.get("source_role") == "eligibility" and receipt.get("scope") == target.RESEARCH and
            receipt.get("period") == period and bool(receipt.get("receipt_id")), "ELIGIBILITY_SOURCE_WRONG_ROLE_OR_SCOPE")
    published, received = map(target.clock, (receipt["published_at"], receipt["received_at"]))
    require(target.clock(receipt["covered_through"]) == cutoff and cutoff <= published <= received <= decision,
            "ELIGIBILITY_SOURCE_WRONG_COVERAGE_OR_RECEIPT_CLOCK")
    require(receipt["bound_artifact_sha256"] == data_sha, "ELIGIBILITY_SOURCE_PAYLOAD_HASH_MISMATCH")
    return received


def verify_coverage(extension, ids, cutoff, received_through, read_bound, read_bytes):
    """Read coverage evidence anchored by the already controller-bound packet."""
    require(extension["eligible_count"] == len(ids) and extension["full_source_count"] >= len(ids) and
            set(extension["dimensions"]) == COVERAGE_DIMENSIONS, "ELIGIBILITY_COVERAGE_OR_DENOMINATOR_MISSING")
    require(extension["full_source_count"] ==
            sum(extension[k] for k in ("eligible_count", "excluded_count", "unknown_count")),
            "ELIGIBILITY_DISPOSITION_DENOMINATOR_MISMATCH")
    require(all(type(extension[k]) is int and extension[k] >= 0
                for k in ("eligible_count", "excluded_count", "unknown_count", "full_source_count")),
            "ELIGIBILITY_DISPOSITION_COUNTS_INVALID")
    independent = read_bound(extension["independent_full_population_count_ref"])
    require(independent["full_source_count"] == extension["full_source_count"]
            and independent["eligible_id_set_sha256"] == NATIVE.digest("\n".join(sorted(ids)).encode())
            and target.clock(independent["covered_through"]) == cutoff, "ELIGIBILITY_INDEPENDENT_COUNT_MISMATCH")
    require(target.clock(extension["covered_through"]) == cutoff, "ELIGIBILITY_COVERAGE_WRONG_CUTOFF")
    for dimension, covering_receipt in extension["dimensions"].items():
        evidence = read_bound(covering_receipt)
        require(evidence["dimension"] == dimension and evidence["complete_through_cutoff"] is True
                and target.clock(evidence["coverage_through"]) == cutoff
                and target.clock(evidence["input_knowledge_through"]) == cutoff
                and evidence["source_purpose"] == "licensed_point_in_time_eligibility"
                and cutoff <= target.clock(evidence["attested_at"]) <= received_through
                and bool(evidence["version"]) and bool(evidence["original_source_refs"]),
                "ELIGIBILITY_ORIGINAL_DIMENSION_PROOF_MISSING")
        base = target.clock(evidence["base_cutoff_at"])
        require(base <= cutoff and evidence["base_source_receipt"] in evidence["original_source_refs"],
                "ELIGIBILITY_BASE_NOT_PROVEN")
        originals = {}
        for source_ref in evidence["original_source_refs"]:
            source = read_bound(source_ref)
            received = target.clock(source["actual_project_received_at"])
            require(bool(source["receipt_id"]) and source["receipt_id"] not in originals
                    and source["purpose"] == "licensed_point_in_time_eligibility"
                    and re.fullmatch(r"[a-f0-9]{64}", source["source_byte_sha256"]) and type(source["source_bytes"]) is int
                    and source["source_bytes"] > 0
                    and target.clock(source["published_at"]) <= received <= received_through,
                    "ELIGIBILITY_UNTRUSTED_ORIGINAL_RECEIPT")
            source_ref = source["original_payload_ref"]
            require(source_ref["sha256"] == source["source_byte_sha256"]
                    and len(read_bytes(source_ref)) == source["source_bytes"], "ELIGIBILITY_ORIGINAL_BYTES_MISMATCH")
            originals[source["receipt_id"]] = (received, target.clock(source["covered_through"]))
        base_receipt = read_bound(evidence["base_source_receipt"])
        received, covered_through = originals[base_receipt["receipt_id"]]
        require(covered_through == base and (base == cutoff or received <= cutoff), "ELIGIBILITY_BASE_CLOCK_MISMATCH")
        covered = base
        for change in evidence["deltas"]:
            start, end = map(target.clock, (change["from_exclusive"], change["through_inclusive"]))
            require(start == covered and start < end <= cutoff
                    and change["source_receipt_id"] in originals
                    and originals[change["source_receipt_id"]][0] <= cutoff
                    and originals[change["source_receipt_id"]][1] == end,
                    "ELIGIBILITY_DELTA_GAP_OR_LATE_INTAKE")
            covered = end
        require(covered == cutoff, "ELIGIBILITY_DELTA_COVERAGE_INCOMPLETE")


def planned_next_open(calendar):
    official = calendar["official_xnas_year_end_schedule"] or {}
    return calendar["original_xnas_next_open_utc"] or official.get("next_open_utc")


def gate(period, admission, decision_label, calendar):
    cutoff = target.clock(calendar["xnas_cutoff_utc"])
    require(datetime.now(timezone.utc) >= cutoff, "MONTH_END_NOT_YET_CLOSED")
    binding = target.PROSPECTIVE_AUTHORIZATIONS.get(admission)
    require(binding is not None, "PROSPECTIVE_ADMISSION_NOT_REGISTERED")
    decision = target.clock(decision_label)
    require(cutoff < decision <= datetime.now(timezone.utc), "DECISION_NOT_ACTUALLY_VISIBLE_AFTER_CLOSE")
    def read_bytes(binding_ref):
        return target.opened(target.HERE, binding_ref)

    def read_bound(binding_ref):
        return json.loads(read_bytes(binding_ref))
    packet = read_bound(binding)
    require(packet["period"] == period and packet["scope"] == target.RESEARCH and packet["schema"] == target.SCHEMA and
            packet["order_authorization"] is False and target.clock(packet["decision_at"]) == decision
            and target.clock(packet["membership_cutoff_at"]) == cutoff, "PROSPECTIVE_SCOPE_OR_CLOCK_MISMATCH")
    source = packet["sources"]["eligibility"]
    receipt = read_bound(source["receipt_ref"])
    received = verify_eligibility_receipt(receipt, period, cutoff, decision, source["data_ref"]["sha256"])
    require(received == target.clock(source["claimed_project_received_at"]), "CLAIMED_RECEIPT_CLOCK_DIFFERS")
    ids = target.bound_ids(read_bound(source["data_ref"]), period, calendar["xnas_cutoff_session"], cutoff, NATIVE)
    verify_coverage(read_bound(packet["eligibility_coverage_ref"]), ids, cutoff, received, read_bound, read_bytes)
    following_open = planned_next_open(calendar)
    return {"status": "ELIGIBILITY_SOURCE_READ_ONLY_READY_FOR_ORIGINAL_02", "eligible_count": len(ids),
            "eligibility_actual_received_at": stamp(received),
            "within_bound_close_to_open_window": decision < target.clock(following_open) if following_open else None,
            "canonical_05_operational_close_calendar_bound": calendar["canonical_05_cash_cores"]["cutoff_close"] is not None,
            "scores_generated": 0, "formal_writes": 0}


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("audit", "plan", "gate"))
    parser.add_argument("--period", default="202612")
    parser.add_argument("--admission-id")
    parser.add_argument("--as-of")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    contract, refs, sessions, _, _ = NATIVE.load_source()
    calendar = schedule(args.period, sessions)
    if args.action == "gate":
        try:
            print(json.dumps(gate(args.period, args.admission_id, args.as_of, calendar)))
        except (ValueError, KeyError, TypeError, OSError) as error:
            print(json.dumps({"status": "REJECTED", "reason": str(error), "calendar": calendar}))
            raise SystemExit(2) from error
        return
    missing = ["ORIGINAL_05_MONTH_END_CALENDAR_UNBOUND"] if calendar["canonical_05_cash_cores"]["cutoff_close"] is None else []
    if planned_next_open(calendar) is None:
        missing.append("ORIGINAL_02_NEXT_EXECUTION_SESSION_UNBOUND")
    if not target.PROSPECTIVE_AUTHORIZATIONS:
        missing.append("PROSPECTIVE_ADMISSION_NOT_REGISTERED")
    plan = {
        "status": "PREFLIGHT_PLANNED_OPEN_DEPENDENCIES", "calendar": calendar, "original_02_calendar": refs["calendar"],
        "actual_source_receipts_accepted": 0, "eligibility_counts": None, "actual_score_or_target": None, "missing": missing,
        "eligibility_roles_expected": sorted(COVERAGE_DIMENSIONS),
        "source_clocks": ["effective cutoff", "source version publication", "input receipt", "coverage attestation receipt",
                          "actual decision", "first following scheduled core session open"],
        "accepted_origin": "One exact-close licensed complete snapshot; or licensed base plus gap-free actually received deltas.",
    }
    if args.action == "plan":
        print(json.dumps(plan))
        return
    require(args.output is not None, "ISOLATED_OUTPUT_REQUIRED")
    output = args.output.resolve()
    require(output.is_relative_to(HERE) and output != HERE, "ISOLATED_OUTPUT_REQUIRED")
    output.mkdir(exist_ok=False)
    observed = {
        "status": "NO_COMPLETE_202611_CLOSE_SOURCE_FOUND",
        "checked_at_utc": stamp(datetime.now(timezone.utc)),
        "historical_original_consumer_positive": historical(contract, sessions),
        "original_05_visible_valuation_wrong_eligibility_purpose": valuation_negative(output),
        "202611_source_inventory": source_inventory(),
        "earlier_directory_and_vendor_cutoff_receipt": ref(HERE.parent / "current_pool_input_candidate/run_001/RESULT.json"),
        "next_month_intake": plan,
        "network_calls": 0, "full_pool_raw_source_bodies_opened": 0, "original_05_bounded_valuation_body_read": True,
        "formal_writes": 0, "scores_generated": 0,
    }
    write(output / "RESULT.json", observed)
    print(json.dumps({"status": observed["status"], "result": ref(output / "RESULT.json")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
