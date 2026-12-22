"""Reconcile the Window 44 opening gaps against exact frozen and permitted local source rows."""
from collections import Counter, defaultdict
import csv
from datetime import date, datetime, timezone
from decimal import Decimal
import gzip
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
CURRENT = HERE.parent / "iec_ravn_nextnav/run-moderator-001/RESULT.json"
CURRENT_SHA = "a23a08318bedfd48069c88e20a485a629d6b22ec4b57548294f565f59a5cf731"
CENSUS = HERE.parent / "formal_gap_batch_triage/run-moderator-001/RESULT.json"
scope = spec_from_file_location("_volume119_existing_original_04", HERE.parent / "verify.py")
existing = module_from_spec(scope)
scope.loader.exec_module(existing)
prior, pool = existing.prior, existing.pool
ROOT = prior.ROOT
FREE = existing.previous.handoff.FREE
ZERO = "NONPOSITIVE_FROZEN_DAILY_VOLUME"
SIDES = ("entry", "exit")
REASON = "MISSING_AUTHORITY_OPEN_TIMESTAMP_AND_EXECUTABLE_QUANTITY"


def exact_local_sources(keys):
    symbols = {key[2] for key in keys}
    dates = {key[0] for key in keys}
    earlier = LANES / "selection/wave34/RESULT.json"
    old = prior.read(earlier)
    history = {row["security_id"]: {
        "historical_symbol": row["historical_symbol"], "class": row["security_class"],
        "historical_cusip": row["historical_cusip"], "observed_earlier_venue": row["historical_venue_evidence"],
        "applies_to_target_date_without_recheck": False,
    } for row in old["per_seat"] if row["security_id"] in {key[3] for key in keys}}
    aliases = symbols | {r["historical_symbol"] for r in history.values()}
    manifest = FREE / "price_manifest.jsonl"
    with manifest.open() as file:
        recorded = [json.loads(line) for line in file if '"adjustment_mode": "raw"' in line
                    and any(f'"symbol": "{symbol}"' in line for symbol in aliases)]
    raw_by_alias = {}
    for item in recorded:
        if item["status"] != "downloaded":
            continue
        ticker = item["symbol"]
        path = FREE / f"raw/kibot/raw/{ticker}.csv"
        bound = prior.pin(path)
        assert all(bound[key] == item[key] for key in ("path", "sha256", "bytes"))
        assert item["license_status"] == "vendor_license_internal_use_archive_no_redistribution"
        assert "not_publication_time" in item["timestamp_semantics"]
        assert ticker not in raw_by_alias
        day_labels = {date.fromisoformat(day).strftime("%m/%d/%Y"): day for day in dates}
        with path.open() as stream:
            rows = [r for r in csv.reader(stream) if r[0] in day_labels]
        exact_days = {day_labels[r[0]]: {"open": r[1], "daily_volume": r[5]} for r in rows}
        assert len(exact_days) == len(rows)
        raw_by_alias[ticker] = {"source": bound, "received_at": item["downloaded_at_utc"], "exact_days": exact_days,
                                "research_status": item["research_status"], "authorized_use": item["license_status"]}

    portfolio = LANES / "portal/business_first_nyse_nasdaq_quote_custody_candidate/MODERATOR_READBACK.json"
    custody = prior.read(portfolio)
    signed = custody["signed_source_inventory"]["native_data"]
    by_session = Counter(item["session"] for item in signed)
    assert len(signed) == custody["signed_source_inventory"]["rows"] == 96
    assert {item["scope"] for item in signed} == {"isolated_synthetic_test_only"}
    assert not (set(by_session) & dates)
    assert custody["signed_source_inventory"]["natively_replayed_positive_fixtures"] == 33
    jpm = custody["actual_NYSE_JPM_receipt"]["archive_response"]
    jpm_origin = ROOT / jpm["path"]
    assert prior.pin(jpm_origin)["sha256"] == jpm["sha256"]
    market = LANES / "business_resume_1209_agent/MODERATOR_QUOTE_PERMISSIONS_VERIFICATION.json"
    market_receipt = prior.read(market)
    denied = market_receipt["opening_input_checks"]
    assert denied["native_open_probe"]["exit"] == 2
    assert denied["native_open_probe"]["body"]["reason"] == "OPEN_INPUT_NO_APPROVED_CURRENT_RUN"
    assert denied["valuation_authority_as_open_feed_refusal"] == "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED"
    assert denied["actual_valuation_receipt_as_open_refusal"] == "OPEN_INPUT_INVALID_SIGNED_ENVELOPE"
    actual_close_dates = sorted({day for r in market_receipt["actual_05_close_batches"].values() for day in r["dates"]})
    assert not (set(actual_close_dates) & dates)

    zoom_index = LANES / "research/wave12/opening_capture.json"
    zoom = prior.read(zoom_index)
    assert zoom["session_date"] not in dates and zoom["full_day_bust_status"] is None
    capture = LANES / "research/wave13/ny4-xnas-tvitch-a-20230822T132000.pcap.zst"
    assert capture.is_file()
    raw_calendar = sorted({endpoint["date"] for seat in old["per_seat"] for endpoint in seat["endpoints"].values()})
    assert not (set(raw_calendar) & dates)
    historical = LANES / "execution/wave29/RESULT.json"
    archived = prior.read(historical)
    assert archived["canonical_readback"]["frozen_pool_admitted"] is False
    return raw_by_alias, history, {
        "kibot_raw_manifest": prior.pin(manifest), "aliases_reviewed": sorted(aliases), "kibot_raw_present": raw_by_alias,
        "earlier_identity_review": prior.pin(earlier), "earlier_identity_correspondences_require_date_check": history,
        "authorized_stock_daily_scope": prior.pin(existing.previous.handoff.VENDOR / "DATA_HANDOFF.md"),
        "managed_opening_native_code": prior.pin(ROOT / "05_数据与运行支撑/Investment_OS_2.0/domains/data_support/managed_open_market.py"),
        "native_05_checks": prior.pin(market), "actual_close_use_only_dates": actual_close_dates,
        "native_05_rejections_observed": {"probe": denied["native_open_probe"]["body"]["reason"],
                                         "close_authority": denied["valuation_authority_as_open_feed_refusal"],
                                         "receipt_cross_use": denied["actual_valuation_receipt_as_open_refusal"]},
        "signed_open_inventory": prior.pin(portfolio), "signed_open_inventory_scope": "isolated_synthetic_test_only",
        "signed_inventory_sessions": dict(by_session), "signed_inventory_exact_scope_intersection": [],
        "nyse_jpm_archive": prior.pin(jpm_origin), "nyse_jpm_use": "outside target scope; indicative research capture only",
        "actual_xnas_partial_public_capture": prior.pin(capture), "actual_xnas_capture_index": prior.pin(zoom_index),
        "actual_xnas_capture_date": zoom["session_date"], "actual_xnas_capture_scope": zoom["source_scope"],
        "different_window_historical_execution_scope": prior.pin(historical),
        "different_window_historical_execution_native_exit_counts": archived["native_exit_counts"],
    }


def original_04(frozen, formal, isolated, current, rows, out):
    matrix, = [r for r in pool.load_json(frozen["original_matrix"]) if r["order"] == 44]
    market = pool.load_json(matrix["market_input"])["benchmark_04_input"]
    reports = {}
    for factor, strategy in matrix["strategies"].items():
        refs = strategy["files"]
        ledger, posted = [pool.load_json(refs[key]) for key in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == posted
        check = prior.build_report(ledger, market | {prior.BENCH: isolated})
        assert check == pool.load_json(current["original_04"][factor]["isolated_04_report"])
        periods = {}
        for i, month in enumerate(prior.SCOPE):
            target = {r["security_id"] for r in rows if r["score_month"] == month}
            left, right = [prior.benchmark_result(prior.BENCH, p | {"periods": [p["periods"][i]]}, ledger, posted["valuations"][i:i + 2])
                           for p in (formal, isolated)]
            assert left["reason"] == right["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
            assert target <= set(left["missing_members"]) & set(right["missing_members"])
            periods[month] = {"formal": len(left["missing_members"]), "isolated": len(right["missing_members"]), "checked_zero_volume": len(target)}
        totals = {key: sum(p[key] for p in periods.values()) for key in ("formal", "isolated", "checked_zero_volume")}
        assert totals == {"formal": 195, "isolated": 178, "checked_zero_volume": 119}
        reports[factor] = {"periods": periods, "totals": totals, "native_replay": prior.save(out / f"{factor}_04_READBACK.json", check)}
    return reports


def run(out):
    current_ref = prior.pin(CURRENT)
    assert current_ref["sha256"] == CURRENT_SHA
    current, census = prior.read(CURRENT), prior.read(CENSUS)
    local = pool.load_json(current["qualified_local_inputs"])
    original_ref = local["original_window"]
    assert original_ref == census["sources"]["original_window"]
    frozen = pool.load_json(original_ref)
    formal = pool.load_json(frozen["exact_same_pool_benchmark_input"])
    isolated = pool.load_json(current["isolated_benchmark"])
    old = pool.load_json(frozen["full_pool_refusal_and_seats"])
    rows = [r for month in prior.SCOPE for r in old[month]["unresolved"] if r["frozen_label_status"] == "valid"]
    assert len(rows) == 119
    assert {(r["score_month"], r["security_id"]) for r in rows} == {
        (r["month"], r["security_id"]) for r in census["seats"] if r["primary_route"] == "positive_volume_or_trade_time_evidence_missing"}
    grouped = defaultdict(list)
    for row in rows:
        for side in SIDES:
            if row[f"{side}_proof"] == ZERO:
                key = (row[f"{side}_at"][:10], row["exchange_at_decision"], row[f"{side}_quote_ticker"], row["security_id"])
                grouped[key].append((side, row))
    assert len(grouped) == 106 and sum(map(len, grouped.values())) == 146
    assert len({key[:3] for key in grouped}) == len(grouped)
    sessions, tickers = sorted({k[0] for k in grouped}), sorted({k[2] for k in grouped})
    sec_ids = {k[3] for k in grouped}
    assert len(sec_ids) == len(tickers) == 70 and {k[1] for k in grouped} == {"NASDAQ"}
    source_index = pool.load_json({"path": str(LANES / "selection/wave20/run/execution_receipt.json"),
                                   "sha256": "0c07830b30579b0ff76dcc5810867705c1439f375e0c84c123bb9c8dfe251168"})
    quote_ref = frozen["raw_05_quotes"]
    assert quote_ref == source_index["inputs"]["quotes"]
    calendar_ref = source_index["inputs"]["calendar"]
    with gzip.open(pool.check_ref(calendar_ref), "rt") as stream:
        calendar = {r["session_date"]: datetime.fromisoformat(r["open"]) for r in csv.DictReader(stream) if r["session_date"] in sessions}
    assert set(calendar) == set(sessions)
    assert all(value.utcoffset() is not None for value in calendar.values())
    perms = {int(v.split(":")[1]) for v in sec_ids}
    quotes = pool.group_table(quote_ref, [("permaticker", "in", sorted(perms)), ("date", "in", list(map(date.fromisoformat, sessions)))],
                              ["permaticker", "date", "ticker", "open", "high", "low", "close", "volume", "zero_volume", "field_issue_mask"])
    quote_grid = {(r["permaticker"], str(r["date"]), r["ticker"]): r for r in quotes}
    assert len(quote_grid) == len(quotes)
    vendor_rows, vendor_ref = prior.vendor_rows("stocks", ["ticker", "date", "open", "high", "low", "close", "closeunadj", "volume", "lastupdated"],
        [("ticker", "in", tickers), ("date", ">=", "2021-01-01"), ("date", "<=", "2021-12-15")])
    daily = {(r["ticker"], r["date"]): r for r in vendor_rows}
    assert len(daily) == len(vendor_rows)
    history = defaultdict(list)
    for bar in vendor_rows:
        if Decimal(bar["volume"]) > 0:
            history[bar["ticker"]].append(bar)
    for values in history.values():
        values.sort(key=lambda bar: bar["date"])
    master_rows, master_ref = prior.vendor_rows("tickers", ["ticker", "permaticker", "cusips", "exchange", "category", "relatedtickers"],
                                               [("table", "==", "stocks"), ("ticker", "in", tickers)])
    master = {"SHARADAR:" + r["permaticker"]: r for r in master_rows if r["permaticker"].isdigit()}
    assert set(master) == sec_ids
    kibot, known_identity, provenance = exact_local_sources(set(grouped))

    requests = []
    counts = Counter()
    for (day, venue, ticker, permanent), affected in sorted(grouped.items()):
        quote = quote_grid[int(permanent.split(":")[1]), day, ticker]
        original_bar = daily[ticker, day]
        assert pool.open_status(quote) == ZERO and quote["zero_volume"] and quote["volume"] == 0
        assert quote["field_issue_mask"] == 0 and master[permanent]["ticker"] == ticker
        assert all(Decimal(str(quote[field])) == Decimal(original_bar[field]) for field in ("open", "high", "low", "close", "volume"))
        previous_positive = next(bar for bar in reversed(history[ticker]) if bar["date"] < day)
        assert len({Decimal(original_bar[f]) for f in ("open", "high", "low", "close")}) == 1
        assert Decimal(original_bar["open"]) == Decimal(previous_positive["close"])
        for side, row in affected:
            assert prior.instant(row[f"{side}_at"]) == calendar[day]
            assert Decimal(row[f"{side}_open"]) == Decimal(original_bar["open"])
            assert Decimal(row[f"{side}_daily_volume"]) == 0 and row[f"{side}_field_issue_mask"] == 0

        identity = known_identity.get(permanent)
        historical_alias = identity["historical_symbol"] if identity else ticker
        candidates = {a: kibot[a]["exact_days"].get(day) for a in {ticker, historical_alias} if a in kibot}
        counts["same_exact_alias_kibot_file_present" if ticker in kibot else "no_exact_alias_cached_kibot_raw_file"] += 1
        counts["kibot_same_or_historically_observed_alias_exact_date_bar"] += sum(value is not None for value in candidates.values())
        request = {"date": day, "scheduled_open_utc": calendar[day].astimezone(timezone.utc).isoformat(), "frozen_exchange": venue,
                   "frozen_mic": "XNAS", "frozen_quote_alias": ticker, "security_id": permanent, "class_from_frozen_membership": affected[0][1]["category_snapshot"],
                   "actual_venue_or_class_must_bind_at_date": True, "vendor_identity_candidates_current_snapshot": master[permanent],
                   "prior_historical_identity_diagnostic": identity, "affected_sides": [{"score_month": r["score_month"], "side": s,
                        "entry_model_status": r["entry_model_status"], "modeled_quantity": r["modeled_quantity"]} for s, r in affected],
                   "raw_vendor_daily_quote": original_bar, "last_positive_daily_diagnostic": {k: previous_positive[k] for k in ("date", "close", "volume")},
                   "frozen_field_issue_mask": quote["field_issue_mask"], "native_status": pool.open_status(quote),
                   "local_kibot_price_only_diagnostics": candidates, "authoritative_open_event_utc": None,
                   "eligible_quantity_in_original_units": None, "authoritative_event_rejected_for_field_mismatch": False,
                   "evidence_status": REASON}
        requests.append(request)
    assert counts["kibot_same_or_historically_observed_alias_exact_date_bar"] == 0
    assert counts["same_exact_alias_kibot_file_present"] == 7
    request_csv = out / "EXACT_OPEN_SOURCE_REQUESTS.csv"
    with request_csv.open("x", newline="", encoding="utf-8") as stream:
        columns = ["date", "scheduled_open_utc", "frozen_mic", "frozen_quote_alias", "security_id", "historical_alias_if_observed",
                   "cusip_candidates_at_vendor_snapshot", "reference_count", "entry_reference_count", "exit_reference_count", "missing"]
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        for item in requests:
            historic = item["prior_historical_identity_diagnostic"]
            sides = Counter(row["side"] for row in item["affected_sides"])
            writer.writerow({k: item[k] for k in columns[:5]} | {
                "historical_alias_if_observed": historic["historical_symbol"] if historic else "",
                "cusip_candidates_at_vendor_snapshot": item["vendor_identity_candidates_current_snapshot"]["cusips"],
                "reference_count": sum(sides.values()), "entry_reference_count": sides["entry"], "exit_reference_count": sides["exit"],
                "missing": REASON})
    readbacks = original_04(frozen, formal, isolated, current, rows, out)
    return {"status": "ALL_119_SEATS_LOCAL_OPEN_PRIMARY_TIME_AND_QUANTITY_BOTH_UNPROVEN", "window": 44,
            "observed_at_utc": datetime.now(timezone.utc).isoformat(), "latest_178_baseline": current_ref, "original_window": original_ref,
            "frozen_quote_source": quote_ref, "licensed_daily_source": vendor_ref, "vendor_identity_source": master_ref,
            "calendar": calendar_ref, "original_census": prior.pin(CENSUS), "formal_missing": 195, "isolated_missing": 178,
            "disjoint_seat_counts": {"only_authoritative_open_time_missing": 0, "only_sufficient_original_unit_quantity_missing": 0,
                                    "both_missing": len(rows), "authoritative_original_present_but_field_mismatch": 0},
            "disjoint_unique_endpoint_counts": {"only_authoritative_open_time_missing": 0, "only_sufficient_original_unit_quantity_missing": 0,
                                                "both_missing": len(grouped), "authoritative_original_present_but_field_mismatch": 0},
            "seat_entry_disposition_counts": dict(Counter(r["entry_model_status"] for r in rows)),
            "endpoint_references": dict(Counter(side for affected in grouped.values() for side, _ in affected)),
            "deduplicated_date_counts": dict(Counter(item["date"] for item in requests)),
            "all_vendor_zero_daily_matches_frozen": len(requests), "all_vendor_flat_equal_last_positive_session_close": len(requests),
            "coverage_search_scope": provenance | {"same_alias_exact_kibot_presence_counts": dict(counts)},
            "requests_csv": prior.pin(request_csv), "endpoints": requests, "native_04": readbacks, "isolated_returns_added": 0,
            "request_type": "Obtain licensed original Nasdaq Opening Cross or official same-window non-execution status, and capability to use event-size in the original research lane. Open/high/low/close or whole-day volume are not raw auction evidence.",
            "minimum_original_record_fields": ["permanent ID, CUSIP and historical share class", "session and listing/execution MIC",
              "event ID, original condition, observed UTC and source/publication clocks", "USD per original security unit, actual auction matched units",
              "independently bound permitted capacity with units for any execution use", "halt, correction/cancel status and actual licensed receipt"],
            "eligibility_block": "Where prior evidence indicates unit or OTC history, establish the dated original eligible security and venue before accepting a print. Unknown entry does not imply a cash holding and unknown exit does not erase a position.",
            "formal_rows_added": 0}


if __name__ == "__main__":
    label, = sys.argv[1:]
    out = HERE / label
    assert out.parent == HERE and label.startswith("run-")
    out.mkdir()
    print(json.dumps(prior.save(out / "RESULT.json", run(out)), ensure_ascii=False))
