"""Bind precisely the two covered Nasdaq dates and replay the unchanged missing-value input."""
from collections import defaultdict
import csv
from datetime import date, datetime
from decimal import Decimal as D, localcontext
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
SEL = HERE.parent
sys.path[:0] = [str(SEL / "wave21"), str(SEL / "wave31"), str(SEL / "wave35")]
import same_pool as model
from audit_spinoff import ARCHIVE, vendor_rows
from audit_membership import ref

PINS = {
    "wave37_result": ("wave37/RESULT.json", "b004781ea4ee6133066822ce89980e1b81bf7d98bbbe278691b0cb924ac6b3f2"),
    "wave37_priority": ("wave37/CLOSURE_PRIORITY.json", "c7ef8ba47ccb96e4dd0d456a3ec00282320a7a4d8fa06b2212f0fd587a7b12ba"),
    "wave37_reports": ("wave37/ISOLATED_04_REPORTS.json", "95f8692e904e357720bc65b955ee17f490e352204a25684bf0ef72e05e8b1c5c"),
    "wave34_raw": ("wave34/RESULT.json", "18606d04542d88f21d7cb739a39e4d0acbc0b1cec36b19ca01fa542dc0d4027f"),
    "historical_short_sale_data": ("wave22/public_capture.json", "5012a17dab5977c4eeeb90ed0d197589d63720ba8cc58adba4fce0b3d92577f4"),
    "licensed_archive_catalogue": ("wave14/review.json", "2028f37f188b126c18b7d40f2b0eb58977b1b2345da6a6b4681f6147d4314501"),
    "original_comparison": ("wave21/comparison.json", "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7"),
    "original_seats": ("wave21/selected_window_seats.csv", "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325"),
}
SPECS = {"ICCH": ("44931Q104", "124155", "2021-02-01",
                 "https://www.sec.gov/Archives/edgar/data/1426094/000139834420003402/fp0050989_sc13ga.htm",
                 "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2025-114"),
         "HVBC": ("40441H105", "123129", "2021-01-04",
                 "https://www.sec.gov/Archives/edgar/data/1109448/000153215520000112/xslForm13F_X01/ACMLInfoTable.xml",
                 "https://nasdaqtrader.com/TraderNews.aspx?id=ECA2023-349")}
NATIVE = SEL.parent / "portal/performance.py"
KIND = "eligible_universe_equal_weight"
ACTION = ("Secure historical Nasdaq TotalView-ITCH raw trade/status stream or a licensed exact UTP/TAQ representation. "
          "Bind the Nasdaq-listed historical share class to the day symbol and CUSIP first. Reconcile the Nasdaq opening "
          "cross, or continuous last-sale-eligible first trade under the frozen execution rule, with sequence completeness, "
          "market center, sale condition, event and dissemination times, raw price, shares, match or control ID, and "
          "subsequent breaks/corrections. Project ingestion time, market dissemination time and vendor capture time remain separate. "
          "An opening price reference message can duplicate the underlying execution and alone does not establish available liquidity.")


def check(passed, reason):
    if not passed:
        raise ValueError(reason)


def rows(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def archival_index(catalogue):
    result = {}
    sources = {k: catalogue["inputs"][k] for k in ("kibot_prices", "kibot_case_prices", "archive_aliases", "archive_objects")}
    for name, link in sources.items():
        path = model.check_ref(link)
        if "kibot" in name:
            items = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
            matches = [i for i in items if (i.get("symbol") or i.get("ticker")) in SPECS]
        else:
            items = rows(path)
            name_fields = ("local_path", "proposed_archive_path", "canonical_local_path")
            matches = [row for row in items if any(re.search(r"(?:^|[/._-])(ICCH|HVBC)(?:$|[/._-])",
                              row.get(k, ""), re.IGNORECASE) for k in name_fields)]
        result[name] = {"source": link, "record_count": len(items), "exact_security_lookup_matches": matches}
    check(not any(row["exact_security_lookup_matches"] for row in result.values()), "MATCHING_LOCAL_TICK_OBJECT_NEEDS_READBACK")
    return result


def read_identity_and_market_day(basis, previous):
    quotes, quotes_ref = vendor_rows("stocks", ["ticker", "date", "open", "high", "low", "close", "closeunadj",
        "volume", "lastupdated"], [[("ticker", "==", "ICCH"), ("date", ">=", "2021-01-29"), ("date", "<=", "2021-02-02")],
                                  [("ticker", "==", "HVBC"), ("date", ">=", "2020-12-31"), ("date", "<=", "2021-01-05")]])
    symbols, identity_ref = vendor_rows("tickers", ["ticker", "permaticker", "name", "cusips", "category", "exchange"],
                        [("ticker", "in", list(SPECS)), ("table", "==", "stocks")])
    idx = {i["ticker"]: i for i in symbols}
    check(idx.keys() == SPECS.keys(), "STABLE_IDENTITY_ROWS_MISSING")
    selected = [case for case in previous["per_seat"] if case["historical_symbol"] in SPECS]
    frozen_seats = {tuple(r[k] for k in ("score_month", "security_id")): r
                    for r in rows(model.check_ref(ref(SEL / "wave21/selected_window_seats.csv")))}
    schedule = model.schedule([{"score_months": ("202012", "202101", "202102")}], basis["input_refs"])
    symbols_for_model = model.read_membership(schedule, basis["input_refs"])
    targets_for_model = {month: {key: row for key, row in group.items() if str(row["permaticker"]) in
                                 {v[1] for v in SPECS.values()}} for month,group in symbols_for_model.items()}
    frozen = model.read_quotes(schedule, targets_for_model, basis["input_refs"]["quotes"])
    receipt = {}
    for sym, (cusip, perm, day, public, retrospective) in SPECS.items():
        actual = idx[sym]
        sec = f"SHARADAR:{perm}"
        check(perm == actual["permaticker"] and cusip in actual["cusips"].split() and
              "Common Stock" in actual["category"], "LICENSED_IDENTITY_NOT_EXACT_COMMON_CLASS")
        tape_map = [r for r in quotes if r["ticker"] == sym]
        old, exact, after = sorted(tape_map, key=lambda row: row["date"])
        frozen_all = frozen[int(perm), date.fromisoformat(day)]
        check(exact["date"] == day and D(exact["volume"]) == frozen_all["volume"] == 0 and
              frozen_all["zero_volume"] and D(exact["open"]) == D(str(frozen_all["open"])) == D(old["close"]) and
              len({D(exact[field]) for field in ("open", "high", "low", "close", "closeunadj")}) == 1 and
              D(old["volume"]) > 0 and D(after["volume"]) > 0,
              "DAILY_LICENSED_BAR_PIT_EVIDENCE_CHANGED")
        affected = []
        for row in selected:
            if row["security_id"] != sec:
                continue
            month, (side,) = row["score_month"], row["missing_sides"]
            source = frozen_seats[month, sec]
            ev = row["endpoints"][side]
            clock = model.clock(ev["scheduled_open_utc"])
            local = clock.astimezone(ZoneInfo("America/New_York"))
            check(ev["date"] == day and ev["licensed_daily_bar"] == exact and
                  (local.hour, local.minute, local.second) == (9, 30, 0) and
                  source[f"{side}_at"] == ev["scheduled_open_utc"] and
                  symbols_for_model[month][sec]["exchange_reconstructed"] == "NASDAQ",
                  "EXACT_SEAT_DATE_OR_REGULAR_MARKET_MISMATCH")
            opens = [source[f"{field}_proof"] for field in ("entry", "exit")]
            check(opens.count("NONPOSITIVE_FROZEN_DAILY_VOLUME") == 1 and
                  opens.count("POSITIVE_FROZEN_DAILY_OPEN") == 1 and source["outcome"] == "UNKNOWN_SLOT",
                  "EXACT_SEAT_MISSING_STATE_CHANGED")
            affected.append({"score_month": month, "security_id": sec, "side": side,
                    "scheduled_open_utc": clock.isoformat(), "local_open": local.isoformat(),
                    "opposite_frozen_daily_open": source["exit_open" if side == "entry" else "entry_open"],
                    "uses_prior_modeled_holding": side == "exit" and bool(source["modeled_quantity"]),
                    "original_modeled_quantity": source["modeled_quantity"] or None,
                    "source_daily_row": exact, "actual_open_price": None, "actual_opening_shares": None,
                    "actual_open_event_at": None, "actual_sip_dissemination_at": None,
                    "actual_vendor_capture_at": None, "actual_project_received_at": None,
                    "actual_open_event_type": None, "formal_return": None, "new_isolated_return": None})
        receipt[sym] = {"subject_cusip": cusip, "security_id": sec, "archive_ticker": actual,
                        "public_identity_before_session": public, "public_identity_corroboration_retrospective": retrospective,
                        "exact_session": day, "licensed_previous_session": old, "exact_licensed_zero_volume_bar": exact,
                        "licensed_following_session": after, "affected_frozen_seats": affected,
                        "required_record_to_unlock": ACTION}
    check(sum(len(v["affected_frozen_seats"]) for v in receipt.values()) == 3, "INCORRECT_TARGET_SEAT_COUNT")
    return receipt, {"raw_vendor_stocks_snapshot": quotes_ref, "raw_vendor_ticker_snapshot": identity_ref,
                     "license_readme": ref(ARCHIVE / "DATA_HANDOFF.md"),
                     "frozen_membership": basis["input_refs"]["eligibility"], "frozen_daily_price": basis["input_refs"]["quotes"]}


def check_native(basis, stage, saved_reports, subject):
    imp = spec_from_file_location("wave38_native_04", NATIVE)
    native = module_from_spec(imp)
    imp.loader.exec_module(native)
    market_ref = ref(SEL / "wave20/run/202012-202101-202102/market_benchmark.json")
    market = model.load_json(market_ref)["benchmark_04_input"]
    outputs = {x["path"].rsplit("/", 1)[-1]: x for x in stage["isolated_artifacts"]}
    packets = model.load_json(outputs["ISOLATED_04_PACKETS.json"])
    topics = {(z["score_month"], z["security_id"]) for q in subject.values() for z in q["affected_frozen_seats"]}
    result = {}
    for strategy, binding in basis["original_strategy_reports"].items():
        ledger = model.load_json(binding["04_input_ref"])
        formal = native.build_report(ledger, market)
        check(formal == model.load_json(binding["report_ref"]), "FORMAL_ORIGINAL_REPORT_CHANGED")
        result[strategy] = {"raw_original_report_unchanged": True, "scenarios": {}}
        for scenario, collection in packets.items():
            counts = {}
            for name, packet in collection.items():
                archived = saved_reports[strategy][scenario][name]
                current = native.build_report(ledger, market | {KIND: packet})
                check(current == archived and "cumulative_net_return_pct" not in current["benchmarks"][KIND],
                      "UNCHANGED_PRIVATE_REPLAY_DIFFERS")
                if name == "arithmetic_preview":
                    subjects_in_benchmarks = set()
                    for month, d, j in zip(("202012", "202101", "202102"), packet["periods"], range(3), strict=True):
                        out = native.benchmark_result(KIND, dict(packet, periods=[d]), ledger, formal["valuations"][j:j+2])
                        subjects_in_benchmarks.update((month, key) for key in out["missing_members"] if (month, key) in topics)
                    check(subjects_in_benchmarks == topics, "MISSED_EXACT_SUBJECTS_OUTSIDE_FROZEN_CANDIDATE")
                counts[name] = {"native_reason": current["benchmarks"][KIND]["reason"], "report_id": current["report_id"]}
            result[strategy]["scenarios"][scenario] = counts
    return result, {"source": ref(NATIVE), "market": market_ref, "original_04_inputs": basis["original_strategy_reports"]}


def main(verify):
    inputs = {k: ref(SEL / name, digest) for k, (name, digest) in PINS.items()}
    incoming = {k: model.load_json(v) for k, v in inputs.items() if k != "original_seats"}
    subjects, source = read_identity_and_market_day(incoming["original_comparison"], incoming["wave34_raw"])
    indices = archival_index(incoming["licensed_archive_catalogue"])
    public_path = HERE / "PUBLIC_ACCESS_READBACK.json"
    inputs["public_access_readback"] = ref(public_path)
    public = model.load_json(inputs["public_access_readback"])
    check(len(public["public_itch_indexes"]) == 6 and all(x["http"]["status"] == 200 and
          not any(x["exact_target_date_filenames"].values()) for x in public["public_itch_indexes"]),
          "PUBLIC_ITCH_SAMPLE_ROUTE_CHANGED")
    check([q["status"] for q in public["public_sample_head_checks"]] == [200, 200, 404, 404, 404, 404],
          "EXACT_PUBLIC_SAMPLE_HEADERS_NEED_REVIEW")
    for d in public["official_status_rss"]:
        check(d["validated_rss"] and not d["target_matches"], "NEW_OFFICIAL_STATUS_EVIDENCE_NEEDS_REVIEW")
    check([q["http"]["status"] for q in public["databento_public_pcap_index"]] == [404, 404, 200],
          "DATABENTO_SAMPLE_COVERAGE_DRIFT")
    check(public["kibot_public_tick_catalogue"]["target_catalogue_rows"].keys() == SPECS.keys(),
          "KIBOT_PUBLIC_CATALOGUE_COVERAGE_CHANGED")
    shorts = defaultdict(list)
    for symbol, (_, _, day, _, _) in SPECS.items():
        ymd = day.replace("-", "")
        for r in incoming["historical_short_sale_data"]["volumes"]:
            if r["date"] != ymd:
                continue
            shorts[symbol].append({"source": r["url"], "family": r["family"], "facility": r["facility"],
                                   "http_status": r.get("status"), "validated_data_file": r["validated_data_file"],
                                   "same_date_rows": r.get("same_date_data_rows"), "target": r["rows"].get(symbol)})
        check(len(shorts[symbol]) == 10 and sum(q["validated_data_file"] for q in shorts[symbol]) == 7 and
              not any(q["target"] for q in shorts[symbol]), "SCOPED_VOLUME_FILES_CHANGED")
    strategy, native_src = check_native(incoming["original_comparison"], incoming["wave37_result"], incoming["wave37_reports"], subjects)
    stages = {
        "state": "NO_ADMISSIBLE_EXACT_NASDAQ_OPEN_IN_CHECKED_ARCHIVE_AND_PUBLIC_SCOPE",
        "subjects": subjects, "affected_exact_market_events": 2, "affected_frozen_seats": 3,
        "new_qualified_event_candidates": 0, "formal_frozen_unknown_before_and_after": [68,68],
        "preexisting_isolated_research_gap_totals_preserved": [32,17,13],
        "local_source_index": indices, "existing_verified_volume_scope": dict(shorts),
        "opening_reconciliation_authorities": {
             "historical_current_official_NASDAQ_route_public_description": "https://www.nasdaqtrader.com/TraderNews.aspx?id=dtn2020-08",
             "historical_OPEN_and_market_listing_reference": "https://listingcenter.nasdaq.com/assets/rulebook/nasdaq/filings/SR-NASDAQ-2014-054.pdf#page=5",
             "ITCH_5_q_and_cancel_layout": "https://www.nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/NQTVITCHSpecification_5.0.pdf",
             "UTP_tape_C_trade_control_format": "https://www.utpplan.com/DOC/utdfspecification.pdf",
             "FINRA_summary_scope": "https://www.finra.org/sites/default/files/2021-06/Regulatory-Notice-21-19.pdf#page=20",
             "Kibot_trade_access": "https://www.kibot.com/api/api-access.html",
             "Databento_public_example_scope": "https://databento.com/pcaps",
             "NYSE_Daily_TAQ_catalogue": "https://www.nyse.com/data-products/catalog/daily-taq/"},
        "native_04_readback": strategy,
        "notes": "Zero-volume placeholders, public sample-catalogue misses, status RSS, scoped aggregate daily volume and vendor product catalogue entries do not give an executable exact-session record or prove absence of a trade. Original 04 was replayed with existing inputs only. No new priced candidate, new vendor trade payload or external permission incurred.",
        "writes_original_label_or_benchmark": False, "source_refs": inputs | source | {"native_original_04":native_src}
    }
    result_path = HERE / "RESULT.json"
    normalized = json.loads(json.dumps(stages, ensure_ascii=False, default=str))
    if verify:
        check(json.loads(result_path.read_bytes()) == normalized, "SEALED_RECEIPT_CHANGED")
    else:
        result_path.write_text(json.dumps(normalized, indent=2, ensure_ascii=False)+"\n")
    print(stages["state"], stages["affected_frozen_seats"], stages["formal_frozen_unknown_before_and_after"])


if __name__ == "__main__":
    check(sys.argv[1:] in (["stage"], ["verify"]), "USE_STAGE_OR_VERIFY")
    with localcontext() as ctx:
        ctx.prec = 48
        main(sys.argv[1] == "verify")
