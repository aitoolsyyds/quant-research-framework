"""Read permitted 2026-11 intake records and the exact bound factor input index."""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from math import isfinite
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

import pandas as pd
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
SEL = HERE.parent
PARALLEL = SEL.parent
PORTAL = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
D = ROOT / "因子研究与量化选股/研究推进_2026-12-01/D_首批指标计算"
OWNER = ROOT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
LOCAL = PORTAL / "local/data_support/quote_batches.sqlite3"
AUTH = PORTAL / "domains/data_support/close_batch_authority.json"
W29 = PARALLEL / "research/wave29/moderator_canonical_intake/CANONICAL_05_PERSISTED.json"
SNAPSHOT = PARALLEL / "portal/moderator_live_source_20261208/RECEIPT.json"
PERIOD = "202611"
MONTH_END = "2026-11-30"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write(name, body):
    (HERE / name).write_text(json.dumps(body, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                             encoding="utf-8")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def stamp(value):
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def native_module():
    spec = spec_from_file_location("wave27_existing_selection", SEL / "selection.py")
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def bounds(table, col):
    field = table.schema.names.index(col)
    stats = [table.metadata.row_group(i).column(field).statistics for i in range(table.num_row_groups)]
    values = [s for s in stats if s and s.has_min_max]
    require(len(values) == table.num_row_groups, f"DATE_FOOTER_INCOMPLETE:{col}")
    return str(min(s.min for s in values)), str(max(s.max for s in values))


def rc(run, cwd, expected, reason=None):
    argv = [sys.executable, "-B", *map(str, run)]
    completed = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=35)
    result = json.loads(completed.stdout) if completed.stdout else None
    require(completed.returncode == expected and (reason is None or result and result.get("reason") == reason),
            f"UNEXPECTED_NATIVE_PROCESS:{completed.returncode}:{completed.stdout}:{completed.stderr}")
    return {"argv": argv, "cwd": str(cwd), "exit_code": completed.returncode, "stderr": completed.stderr,
            "output": result}


def approved_daily():
    original = digest(LOCAL)
    w29 = load(W29)
    require(w29["sqlite_sha256"] == original, "DAILY_LINKED_SOURCE_CHANGED")
    with closing(sqlite3.connect(LOCAL.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "CLOSE_BATCH_DB_CORRUPT")
        stored = db.execute("select id,body from portal_records where kind=? order by id",
                            ("05_close_batch",)).fetchall()
    authorities = load(AUTH)
    require({k for k,_ in stored} == set(authorities["batches"]) == {w29["batch"]}, "DAILY_BATCH_INVENTORY_CHANGED")
    source = load(SNAPSHOT)
    actual_days = [(ticker, day) for ticker, day in source["present_instruments_with_dates"]]
    (_, encoded), = stored
    body = json.loads(encoded)
    require(len(actual_days) == 4 and len(body["proof"]["rows"]) == 4 and
            body["registered_at"] == w29["durable_registered_at"], "DAILY_BATCH_RECEIPT_MISMATCH")
    state = HERE / "isolated_daily_state"
    state.mkdir(exist_ok=True, mode=0o700)
    clone = state / LOCAL.name
    shutil.copyfile(LOCAL, clone)
    clone.chmod(0o600)
    argv = ["-m", "domains.data_support.close_batches", "read-session", "--state", state,
            "--as-of", w29["durable_registered_at"], "--session"]
    miss = rc([*argv, MONTH_END], PORTAL, 2, "CLOSE_BATCH_NOT_VISIBLE")
    hit = rc([*argv, "2026-12-07"], PORTAL, 0)
    require(hit["output"]["marks_only"] and len(hit["output"]["revisions"]) == 2
            and digest(LOCAL) == digest(clone) == original, "EOD_SCOPE_OR_REGISTRY_MUTATED")
    return {
        "registered_batches": len(stored), "actual_source_receipt": source["response_received_at"],
        "registered_time": w29["durable_registered_at"], "actual_date_universe_pairs": actual_days,
        "field_projection": source["parameters_without_credential"]["fields"].split(","),
        "month_end_rows": sum(d == MONTH_END for _, d in actual_days),
        "commands": [miss, hit],
    }


def audit():
    native = native_module()
    contract, refs, sessions, manifest, schedule = native.load_source()
    require(not any(p == PERIOD for _, p in manifest) and not any(p == PERIOD for _, p in schedule),
            "202611_SCORE_INPUT_ALREADY_EXISTS")
    calendar = {pd.Period(day, freq="M"): day for day, _, _ in sessions}
    lookup = {day: (opening, close) for day, opening, close in sessions}
    month = pd.Period(PERIOD, freq="M")
    score_at = lookup[MONTH_END][1] + timedelta(seconds=1)
    required_momentum = [calendar[p] for p in pd.period_range(month - 12, month - 1, freq="M")]
    require(calendar[month] == MONTH_END and required_momentum[0] == "2025-11-28"
            and required_momentum[-1] == "2026-10-30", "NEED_EXACT_EXCHANGE_MONTH_ENDS")
    input_index = load(D / "input_interface.json")
    source_pins = {SEL/"selection.py", SEL/"policy.json", D/"input_interface.json", D/"factor_specs.json", native.CONTRACT,
                   native.EXPORT/"manifest.json", native.EXPORT/"input_bindings.json", Path(refs["calendar"]["path"]),
                   LOCAL, AUTH, W29, SNAPSHOT, OWNER/"DATA_HANDOFF.md", OWNER/"download_manifest.json",
                   OWNER/"drive_receipts/index_files_verified.json", OWNER/"drive_receipts/full_archives_verified.json"}
    bound = {}
    for entry in input_index["source_bindings"]:
        path = Path(entry["path"])
        require(digest(path) == entry["sha256"] and path.stat().st_size == entry["bytes"],
                f"INPUT_INDEX_BINDING_CHANGED:{entry['role']}")
        source_pins.add(path)
        bound[entry["role"]] = path
    membership = pq.ParquetFile(bound["eligibility"])
    quotes = pq.ParquetFile(bound["quotes"])
    ary = pq.ParquetFile(bound["annual_assets"])
    current_members = pq.read_table(bound["eligibility"], columns=["permaticker"],
                                    filters=[("score_month", "==", int(PERIOD))])
    quote_rows = pq.read_table(bound["quotes"], columns=["permaticker", "date", "closeadj", "zero_volume"],
        filters=[("date", "in", list(map(date.fromisoformat, [*required_momentum, MONTH_END])))])
    counts, usable, duplicates = Counter(), defaultdict(set), set()
    for row in quote_rows.to_pylist():
        day, security = str(row["date"]), row["permaticker"]
        key = day, security
        require(key not in duplicates, "BOUND_DATE_SECURITY_DUPLICATE")
        duplicates.add(key)
        counts[day] += 1
        value = row["closeadj"]
        if value is not None and isfinite(value) and value > 0:
            usable[day].add(security)
    all_endpoints = set.intersection(*(usable[d] for d in required_momentum))
    require(len(current_members) == counts[MONTH_END] == 0, "CURRENT_FROZEN_INDEX_DIFFERS")
    annual_range = bounds(ary, "date")
    eligible_clock = bounds(membership, "score_month")
    date_bounds = bounds(quotes, "date")
    require(eligible_clock[1] == "202512" and date_bounds[1] == "2026-11-02"
            and annual_range[1] == "2026-11-19", "BOUND_INDEX_TIME_RANGE_CHANGED")
    annual = pq.read_table(bound["annual_assets"], columns=["permaticker", "dimension", "date", "reportperiod",
                                                              "available_after_close_utc", "currency_metadata_at_snapshot"])
    annual_seen = set()
    annual_reports = defaultdict(set)
    filing_nov_rows = Counter()
    for row in annual.to_pylist():
        visible = row["available_after_close_utc"]
        if row["dimension"] != "ARY" or visible is None or datetime.fromisoformat(str(visible)) > score_at:
            continue
        security, filed, report = row["permaticker"], str(row["date"]), str(row["reportperiod"])
        annual_seen.add(security)
        annual_reports[security].add(report)
        if filed.startswith("2026-11"):
            filing_nov_rows[filed] += 1
    metadata = load(OWNER / "download_manifest.json")
    source_receipts = {}
    for table in ("stocks", "fundamentals", "actions", "tickers"):
        evidence_path, archive_audit = OWNER/f"evidence/{table}.json", OWNER/f"clean/{table}.audit.json"
        source_pins.update((evidence_path, archive_audit))
        evidence = load(evidence_path)
        advertised, = [r for r in metadata["tables"] if r["table"] == table]
        require(advertised == evidence and evidence["status"] == "DOWNLOADED", "ORIGINAL_ARCHIVE_RECEIPT_CHANGED")
        summary = load(archive_audit)
        data = OWNER/f"clean/{table}.parquet"
        require(data.stat().st_size == summary["parquet_bytes"] and summary["source_sha256"] == evidence["sha256"],
                "ARCHIVE_DERIVATIVE_SIZE_OR_PREVIOUS_SOURCE_SHA_MISMATCH")
        pf = pq.ParquetFile(data)
        actual_range = bounds(pf, "date" if table != "tickers" else "lastpricedate")
        require(actual_range[1] == summary["date_ranges"]["date" if table != "tickers" else "lastpricedate"][1],
                "ARCHIVE_MAX_DATE_CHANGED")
        source_receipts[table] = {
            "received_finished_at": evidence["completed_at"], "date_range": actual_range,
            "asof_scope": "max date is a field statistic; full snapshot receipt is a separate clock",
            "parquet_rows": pf.metadata.num_rows, "previous_authoritative_full_sha256": summary["parquet_sha256"],
            "current_check": "parquet footer and byte count, original receipt and prior audit SHA; no bulk scan",
        }
    require(datetime.fromisoformat(source_receipts["stocks"]["received_finished_at"]) < lookup[MONTH_END][0]
            and source_receipts["stocks"]["date_range"][1] == "2026-11-27", "BASE_PRICE_RECEIPT_TIME_CHANGED")
    drive = HERE / "drive_boundary.json"
    drive_check = load(drive)
    require(drive_check["connector_profile_verified"] and not drive_check["archive_owner_matches_connected_profile"]
            and not drive_check["external_archive_listing_attempted"], "CLOUD_BOUNDARY_DIFFERS")
    source_pins.add(drive)
    result = {
        "status": "REAL_202611_POOL_AND_BOTH_FACTOR_BATCHES_UNAVAILABLE",
        "market_close_utc": stamp(lookup[MONTH_END][1]), "legacy_rule_clock_utc": stamp(score_at),
        "actual_202611_prospective_decision_at": None, "frozen_manifest_batches": len(manifest),
        "frozen_registered_202611_batches": 0,
        "approved_daily": approved_daily(), "archive_receipt_and_index_ranges": source_receipts,
        "month_end_qualification": {
            "input_scope_score_months": eligible_clock, "202611_rows": len(current_members),
            "202611_mother_denominator": None, "stock_bound_20261130_rows": counts[MONTH_END],
            "note": "Exact month-end quote was a separate field in the frozen membership policy. Missing prices cannot stand in for month-end qualification or imply an empty eligible universe.",
        },
        "Mom12m": {
            "role_of_scoring_month_end_close": "This month sets the cohort and observation clock; its close is not a return endpoint in the 12-1 expression.",
            "bound_quote_date_range": date_bounds,
            "required_exact_price_dates": [{"trade_date": d, "all_bound_price_rows": counts[d],
                                            "positive_closeadj_rows": len(usable[d])} for d in required_momentum],
            "unrestricted_positive_closeadj_ids_at_all_12_dates": len(all_endpoints),
            "coverage_against_actual_202611_pool": None, "real_factor_values_emitted": 0,
        },
        "AssetGrowth": {
            "bound_ARY_filing_date_range": annual_range,
            "last_bound_ARY_model_available_at": bounds(ary, "available_after_close_utc")[1],
            "bound_ARY_ids_with_clocks_up_to_legacy_reference": len(annual_seen),
            "bound_ARY_ids_with_at_least_two_distinct_report_ends_only": sum(len(v) >= 2 for v in annual_reports.values()),
            "november_bound_ARY_visible_rows_by_filing_date": dict(sorted(filing_nov_rows.items())),
            "proven_current_FY_pair_count_for_eligible_pool": None,
            "scope": "Counts describe the input stock only. They do not validate consecutive actual fiscal years, selected ARY vintages, currency, issuer notices or 202611 membership.",
            "real_factor_values_emitted": 0,
        },
        "source_pins": [{"path": str(p), "sha256": digest(p)} for p in sorted(source_pins)],
        "external": {"new_paid_queries": 0, "market_data_queries": 0, "drive_profile_boundary": drive_check,
                     "cloud_boundary": "Saved private archive/index receipts read locally. Connected Drive profile belongs to a different account than the approved archive owner. Target folders were not listed and remote additions remain unverified."},
    }
    write("coverage.json", result)
    print(f"PASS: Mom12m exact source endpoints {sum(bool(counts[d]) for d in required_momentum)}/12, "
          f"complete positive-close IDs before eligibility filter {len(all_endpoints)}.")
    print("PASS: native 05 replay confirms zero Nov 30 registered prices; real 202611 eligibility and both score batches absent.")


if __name__ == "__main__":
    audit()
