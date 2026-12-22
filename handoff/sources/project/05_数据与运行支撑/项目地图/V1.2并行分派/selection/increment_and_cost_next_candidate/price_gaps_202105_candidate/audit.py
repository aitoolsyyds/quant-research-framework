"""Read only the exact June/July opening gaps already refused by original 04."""
from collections import Counter
from csv import DictReader, reader
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction
from hashlib import file_digest
import json
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
SELECTION = HERE.parents[1]
LANES = SELECTION.parent
PROJECT = LANES.parents[2]
DATA = PROJECT / "因子研究与量化选股/研究数据"
FREE = DATA / "纳斯达克免费数据获取_2026-11-30"
ARCHIVE = DATA / "历史资格研究批次与归档边界_2026-11-30/derived"
VENDOR = DATA / "Sharadar全历史_2026-12-01"
SOURCE_RECEIPTS = DATA / "Sharadar研究适用性审查_2026-12-01/derived/source_receipts_snapshot.json"
BASE = HERE.parent / "run_002"
MONTH = "202105"
START, END = "2021-06-01T13:30:00+00:00", "2021-07-01T13:30:00+00:00"
DAYS = (START[:10], END[:10])
CASH = {"SHARADAR:119301": ("PTVCA", "74368L104", "2021-06-01 before XNAS open"),
        "SHARADAR:192866": ("STND", "85303B100", "2021-05-28 effective, before next XNAS open"),
        "SHARADAR:199918": ("PTVCB", "74368L203", "2021-06-01 before XNAS open")}
UNITS = {"SHARADAR:633448": ("HOLUU", "435063201", "ASTRW", "04634X111", "ASTR", ["HOLUW", "ASTRW1", "HOLUW1"]),
         "SHARADAR:633449": ("HECCU", "443761200", "TALKW", "87427V111", "TALK", ["HECCW", "TALKW1", "HECCW1"]),
         "SHARADAR:634058": ("ACACU", "G0103T121", "MYPSW", "72815G116", "MYPS", ["ACACU1", "ACACW", "MYPSW1"])}
sys.path[:0] = [str(SELECTION / "wave21"), str(SELECTION / "wave31"), str(LANES / "portal"),
                str(LANES / "execution/wave5")]
import same_pool as pool
from find_overlap import checked_price
from audit_spinoff import vendor_rows
from performance import benchmark_result


def require(ok, message):
    if not ok:
        raise ValueError(message)


def json_file(path):
    return json.loads(path.read_bytes())


def ref(path):
    with path.open("rb") as source:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(source, "sha256").hexdigest()}


def write(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
    return ref(path)


def json_rows(path):
    with path.open() as stream:
        return [json.loads(line) for line in stream if line.strip()]


def venue_aliases():
    _, label_refs, refs, _, _ = pool.load_inputs()
    timeline = pool.schedule([{"score_months": [MONTH]}], refs)
    members = pool.read_membership(timeline, refs)
    rows = pool.label_rows(MONTH, timeline[MONTH], members[MONTH], label_refs[MONTH])
    require([stamp.isoformat() for stamp in timeline[MONTH][2:]] == [START, END],
            "ORIGINAL_MARKET_OPEN_TIMELINE_CHANGED")
    base = BASE / "MOTHER_POOL_UNKNOWN.json"
    initial = json_file(base)[MONTH]
    missing = initial["unknown"]
    seats = {sid: v for sid, v in missing.items() if v["label"] == "missing_quote"
             or v["label"] == "valid" and v["exit"] in {"UNPROVEN_ENTRY_OPEN", "UNPROVEN_EXIT_OPEN"}}
    require(set(seats) == set(CASH) | set(UNITS) |
            {sid for sid, v in seats.items() if v["label"] == "valid"} and len(seats) == 34,
            "NOT_THE_ORIGINAL_6_FROZEN_AND_28_PRICE_ONLY_REJECTIONS")
    subset = {MONTH: {sid: members[MONTH][sid] for sid in seats}}
    grid = pool.read_quotes(timeline, subset, refs["quotes"])
    master, master_ref = vendor_rows("tickers", ["ticker", "permaticker", "table", "cusips", "category", "exchange",
                                              "relatedtickers", "firstpricedate", "lastpricedate"],
                                     [("permaticker", "in", [str(x["permaticker"]) for x in subset[MONTH].values()])])
    by_id, out = {}, {}
    for value in master:
        sid = "SHARADAR:" + value["permaticker"]
        by_id.setdefault(sid, []).append(value)
    required = {}
    for sid, missing_state in seats.items():
        member = subset[MONTH][sid]
        label = rows[sid]
        require(label["label_status"] == missing_state["label"], "FROZEN_LABEL_DIFFERS")
        default_symbol = member["ticker_canonical"]
        raw_identity = by_id.get(sid, [])
        queries = {default_symbol, *(row["ticker"] for row in raw_identity)}
        existing = {}
        for day in DAYS:
            observation = grid.get((member["permaticker"], date.fromisoformat(day)))
            if observation:
                observation = observation | {"date": day}
                queries.add(observation["ticker"])
            existing[day] = observation
        if sid in CASH:
            queries.add(CASH[sid][0])
            search_days = ("2021-05-28", *DAYS)
            specific = {"kind": "old_issue_no_new_position_at_June_1",
                        "historical_identity": list(CASH[sid]),
                        "earlier_terminal_claim_not_a_new_buy": True}
            need_days = [DAYS[0]]
        elif sid in UNITS:
            unit, old_cusip, warrant, warrant_cusip, successor, extra = UNITS[sid]
            queries.update((unit, warrant, successor, *extra))
            search_days = DAYS
            specific = {"kind": "corporate_action_involving_unit", "original_unit": unit, "original_cusip": old_cusip,
                        "required_warrant": warrant, "warrant_cusip": warrant_cusip, "common_alias": successor,
                        "warrant_search_aliases": [warrant, *extra]}
            need_days = list(DAYS if sid == "SHARADAR:634058" else DAYS[1:])
        else:
            search_days = DAYS
            specific = {"kind": "frozen_economic_label_valid_but_open_not_proven"}
            need_days = [DAYS[0] if missing_state["exit"] == "UNPROVEN_ENTRY_OPEN" else DAYS[1]]
        # Numeric vendor suffixes are only potential aliases, never an economic ID join.
        for symbol in list(queries):
            stripped = re.sub(r"(?<=[A-Z])1$", "", symbol)
            if stripped != symbol:
                queries.add(stripped)
        original_gate = {}
        original_grid = {(sid, day): row for day, row in existing.items() if row is not None}
        for day in DAYS:
            try:
                price = checked_price(original_grid, sid, day+"T13:30:00+00:00")
                original_gate[day] = {"qualified_open": str(price)}
            except ValueError as error:
                original_gate[day] = {"refusal": str(error), "frozen_display_status": pool.open_status(existing[day])}
        mapping = {"permanent_id": sid, "ticker_in_frozen_pool": default_symbol,
                   "past_due_dates": need_days, "local_search_dates": search_days,
                   "exact_vendor_master_matches": raw_identity,
                   "bound_label": {k: label.get(k) for k in ("label_status", "signal_available_at",
                          "expected_entry_at", "expected_exit_at", "entry_at", "exit_at")},
                   "prior_04_class": missing_state, "local_aliases": sorted(queries),
                   "frozen_open_rows": existing, "original_03_execution_open_gate": original_gate,
                   "specific_context": specific}
        out[sid] = mapping
        for token in queries:
            required.setdefault(token, set()).add(sid)
    return initial, out, required, {
        "original_monthly_gap_file": ref(base), "frozen_1m_labels": label_refs[MONTH],
        "frozen_quote_projection": refs["quotes"], "calendar": refs["calendar"],
        "licensed_source_rights": refs["source_rights"], "raw_tickers": master_ref}


def local_prices(required, clocks):
    names = sorted(required)
    listed_days = sorted({d for row in clocks.values() for d in row["local_search_dates"]})
    columns = ["ticker", "date", "open", "close", "closeunadj", "volume", "lastupdated"]
    counts, documents = {}, {}
    prices, docs = vendor_rows("stocks", columns, [("ticker", "in", names), ("date", "in", listed_days)])
    documents["raw_sharadar_stocks"] = docs
    act, docs = vendor_rows("actions", ["ticker", "date", "action", "value", "contraticker"],
                            [("ticker", "in", names), ("date", ">=", "2021-05-27"), ("date", "<=", "2021-07-02")])
    documents["raw_sharadar_actions"] = docs
    receipts = {row["table"]: row for row in json_file(SOURCE_RECEIPTS)["sources"]}
    for table in ("stocks", "actions", "tickers"):
        row = receipts[table]
        require(row["status"] == "DOWNLOADED" and datetime.fromisoformat(row["completed_at"]).year == 2026,
                "POTENTIAL_EARLIER_REAL_PROJECT_RECEIPT_NEEDS_REVIEW")
    documents["actual_sharadar_project_receive_archive"] = ref(SOURCE_RECEIPTS)
    counts["sharadar"] = {"searched_exact_symbols": len(names), "stock_rows": len(prices), "action_rows": len(act),
                         "actual_project_receipts": {k: receipts[k]["completed_at"] for k in ("stocks", "actions", "tickers")},
                         "market_timestamp_fields": ["date"], "historical_trade_and_intake_ticks_in_schema": 0}
    kibot = {}
    for name in ("price_manifest.jsonl", "case_price_manifest.jsonl"):
        path = FREE / name
        docs = ref(path)
        rows = json_rows(path)
        counts[name] = {"manifest": docs, "manifest_rows": len(rows),
                        "matched_symbols": sorted({r.get("symbol") for r in rows if r.get("symbol") in required})}
        for obj in rows:
            ticker = obj.get("symbol")
            if ticker not in required or obj.get("status") != "downloaded" or obj.get("adjustment_mode") != "raw":
                continue
            price = Path(obj["path"])
            require(price.is_relative_to(FREE) and price.resolve() == price
                    and obj["license_status"] == "vendor_license_internal_use_archive_no_redistribution"
                    and obj["sha256"] == ref(price)["sha256"], "EXACT_LICENSED_KIBOT_ARCHIVE_DRIFT")
            segments = {datetime.fromisoformat(d).strftime("%m/%d/%Y") for sid in required[ticker]
                        for d in clocks[sid]["local_search_dates"]}
            with price.open(newline="") as stream:
                actual = [dict(zip(("date", "open", "high", "low", "close", "volume"), r, strict=True))
                          for r in reader(stream) if r and r[0] in segments]
            kibot.setdefault(ticker, []).append({"original": ref(price), "rows": actual,
                         "market_clock": obj.get("timestamp_semantics"), "receipt": obj.get("downloaded_at_utc")})
    for fname, column in (("archive_path_aliases.csv", "local_path"), ("archive_unique_objects.csv", "canonical_local_path")):
        path = ARCHIVE / fname
        with path.open(newline="") as handle:
            rows = list(DictReader(handle))
        counts[fname] = {"source": ref(path), "index_rows": len(rows),
                         "matching_name_rows": sum(Path(row[column]).stem in required for row in rows),
                         "matched_stems": sorted({Path(row[column]).stem for row in rows if Path(row[column]).stem in required})}
    return prices, act, kibot, counts, documents


def verify_04(known):
    packet_path = BASE / "original_202105_benchmark_input.json"
    original = json_file(packet_path)
    keys = "eligible_universe_equal_weight"
    packet = original[keys]
    require(len(packet["periods"]) == 1, "WRONG_04_PERIOD_SCOPE")
    period = packet["periods"][0]
    require(period["start_at"] == START and period["end_at"] == END
            and len(period["eligibility"]["members"]) == 2913
            and sorted(k for k, value in period["member_gross_returns"].items() if value is None) == sorted(known),
            "ORIGINAL_04_FROZEN_POOL_OR_MISSING_KEYS_MOVED")
    values = {}
    for name in ("Mom12m", "AssetGrowth"):
        directory = BASE / ("original_202105_" + name)
        input_04, old_report = directory / "04_input.json", directory / "04_report.json"
        ledger = json_file(input_04)
        archive = json_file(old_report)
        old = archive["benchmarks"][keys]
        current = benchmark_result(keys, packet, ledger, archive["valuations"])
        require(current == old and old["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING",
                "ORIGINAL_04_NO_LONGER_REFUSES_THE_SAME_SEATS")
        values[name] = {"read_only_existing_input": ref(input_04), "read_only_existing_report": ref(old_report),
                        "native_reason": current["reason"], "native_status": current["status"],
                        "expected_members": len(known), "same_exact_members": True}
    return {"source_packet": ref(packet_path), "original_benchmark_function": ref(LANES / "portal/performance.py"),
            "actual_original_refusals": values}


def run():
    initial, scope, inputs, origins = venue_aliases()
    prices, actions, kibot, coverage, sources = local_prices(inputs, scope)
    unsupported_rows = {}
    for sid, row in scope.items():
        aliases, search_dates = set(row["local_aliases"]), set(row["local_search_dates"])
        stock = [r for r in prices if r["ticker"] in aliases and r["date"] in search_dates]
        action = [r for r in actions if r["ticker"] in aliases]
        paid_around_open = [r for r in stock if r["date"] in row["past_due_dates"]
                            and r["open"] and r["volume"] and Decimal(r["open"]) > 0 and Decimal(r["volume"]) > 0]
        row["alternate_daily_rows"] = stock
        row["vendor_local_dated_actions"] = action
        row["alternate_kibot_raw_rows"] = {name: kibot[name] for name in sorted(aliases & set(kibot))}
        row["priced_day_candidates_are_archived_late_or_distinct_identity"] = paid_around_open
        row["historical_approved_market_event_and_project_receipt"] = None
        denied = ""
        if sid in CASH:
            denied = "NO_ORIGINAL_BUY_AT_JUNE_1; CASH_FROM_PRIOR_WINDOW_REQUIRES_PRIOR_OWNERSHIP; RETAINING_BUDGET_REQUIRES_APPROVED_RULE"
        elif sid in UNITS:
            denied = ("ORIGINAL_UNIT_ENTRY_IS_UNPROVEN; THEN_REQUIRE_SAME_WARRANT_AT_JULY_1" if sid == "SHARADAR:634058"
                      else "REQUIRE_SAME_WARRANT_QUALIFYING_JULY_1_OPEN_AND_HISTORICAL_RECEIPT")
        else:
            denied = "REQUIRE_REAL_APPROVED_SAME_SECURITY_OPEN_AND_HISTORICAL_RECEIPT; DAILY_CARRY_FORWARD_OR_LATE_ARCHIVE_REJECTED"
        row["reason_unclosed"] = denied
        if paid_around_open:
            unsupported_rows[sid] = paid_around_open
    local = {"protected_inputs": origins | sources, "archive_coverage": coverage, "scope": scope,
             "alternate_price_rows_require_time_or_identity_review": unsupported_rows}
    additional = {
        "prior_option_itch_wrong_date": ref(LANES / "research/wave12/RESULT.json"),
        "separate_theoretical_cash_policy": ref(SELECTION / "wave11/cash_counterfactual.json"),
        "exact_warrant_source_limit": ref(SELECTION / "wave14/review.json"),
        "STND_and_PTVCB_public_term_routes": ref(SELECTION / "wave5/public_terms.json"),
        "PTVCA_public_term_routes": ref(SELECTION / "wave9/public_terms.json"),
    }
    actual_itch = json_file(Path(additional["prior_option_itch_wrong_date"]["path"]))["business_evidence"]["native_event"]
    require(actual_itch["symbol"] == "ZM" and actual_itch["exchange_event_utc"].startswith("2023-08-22"),
            "KNOWN_LOCAL_SAMPLE_SCOPE_CHANGED")
    return {"status": "NO_SAME_TIME_LOCAL_PRICE_OR_INTAKE_CLOSURE_ORIGINAL_04_REFUSAL_REPRODUCED",
            "verified_at_utc": datetime.now(timezone.utc).isoformat(),
            "original_open_to_open": [START, END], "closing_observation_semantics": "next month first trading-day open",
            "entry_observation_semantics": "first trading-day open strictly after May 28 score cutoff",
            "price_scope": dict(Counter(r["prior_04_class"]["exit"] for r in scope.values())),
            "excluded_action_only": len(initial["unknown"])-len(scope), "formal_unknown_before": len(initial["unknown"]),
            "formal_unknown_after": len(initial["unknown"]), "new_label_or_approved_receipt": 0,
            "original_04": verify_04(initial["unknown"]), "local_search": local,
            "supporting_prior_material": additional, "excluded_archive_scope": {
                "symbol": actual_itch["symbol"], "event_utc": actual_itch["exchange_event_utc"]},
            "network_calls": 0, "shared_state_writes": 0}


if __name__ == "__main__":
    name, = sys.argv[1:]
    require(re.fullmatch(r"[A-Za-z0-9_-]+", name) is not None, "PRIVATE_OUTPUT_NAME_REQUIRED")
    output = HERE / name
    output.mkdir()
    print(json.dumps(write(output / "RESULT.json", run()), ensure_ascii=False))
