"""Trace three original 02 venue admissions and test their 04 coverage impact privately."""
from copy import deepcopy
import csv
from datetime import datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from xml.etree import ElementTree as XML
from zipfile import ZipFile


HERE = Path(__file__).resolve().parent
VENUE_REVIEW = HERE.parent / "volume_119_opening_triage/CONTROLLER_DATED_VENUE_CONFLICTS.json"
VENUE_SHA = "7d23c124202c8adda47c701b7a845c12d57809cc3b8dea036067ea7dc96a0d14"
VOLUME_119 = HERE.parent / "volume_119_opening_triage/run-moderator-001/RESULT.json"
VOLUME_SHA = "05013f8bf71feab1907389c0b68217ad84e0f41a2be3dfedb837eb06993d967c"
spec = spec_from_file_location("_venue_original_receivers", HERE.parent / "verify.py")
existing = module_from_spec(spec)
spec.loader.exec_module(existing)
prior, pool = existing.prior, existing.pool
ROOT = prior.ROOT
LANES = HERE.parents[1]
V1 = existing.previous.handoff.VENDOR.parent / "Sharadar研究适用性审查_2026-12-01"
V2 = V1 / "review_batch_v2"
SECURITIES = {"IBAL": 123824, "MFCO": 124415, "PARF": 199443}
PERMANENT = {f"SHARADAR:{value}" for value in SECURITIES.values()}
OFFICIAL_STATS = "https://nasdaqtrader.com/content/marketstatistics/marketshare/2021/"
OTC_SOURCES = [
    {"symbol": "IBAL", "locator": "2021 Form 10-K Part II Item 5, quoted OTC Pink and quarter-level bids",
     "url": "https://www.sec.gov/Archives/edgar/data/781902/000160706222000130/ibal103121form10k.htm"},
    {"symbol": "IBAL", "locator": "September 2, 2021 event Schedule 13D/A cover identifies common CUSIP 459041109",
     "url": "https://www.sec.gov/Archives/edgar/data/781902/000110465921112830/tm2126943d1_sc13da.htm"},
    {"symbol": "MFCO", "locator": "Issuer notice states Nasdaq listing suspension at the May 7, 2007 open and Pink Sheets eligibility",
     "url": "https://www.sec.gov/Archives/edgar/data/716688/000071668807000011/news050407.pdf#page=1"},
    {"symbol": "MFCO", "locator": "Issuer OTC Pink disclosure §2: common CUSIP 595176108 and August 27, 2021 identity snapshot",
     "url": "https://www.marketscreener.com/quote/stock/MICROWAVE-FILTER-COMPANY--120787284/news/Microwave-Filter-Annual-Report-37426698/"},
    {"symbol": "PARF", "locator": "2018 Form 10-K Item 5 characterizes its common stock as OTC Pink; does not enumerate 2021 dates",
     "url": "https://www.sec.gov/Archives/edgar/data/76149/000114420419017366/tv516893_10k.htm"},
    {"symbol": "PARF", "locator": "June 2021 brokerage reference matches PARF to CUSIP 699058103 without daily exchange status",
     "url": "https://www.allianzbank.it/content/dam/onemarketing/azit/allianzbank-it/trasparenza/altre-informazioni-ai-sensi-della-normativa-finanziaria/Lista-Azioni-Negoziabili_ed-giugno-2021.pdf#page=34"},
]


def public_volume_scopes():
    ns = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    paths = [HERE / "public_reference" / f"{universe}2021{month}.xlsx" for universe in ("NASDAQ", "Listed")
             for month in ("08", "09", "10", "11", "12")]
    http_path = HERE / "public_reference/HTTP_READBACK.json"
    receipts = {r["url"].rsplit("/", 1)[-1]: r for r in prior.read(http_path)}
    checks = []
    for path in paths:
        bound = prior.pin(path)
        if path.name in receipts:
            assert receipts[path.name]["http_status"] == 200
            assert all(receipts[path.name][k] == bound[k] for k in ("sha256", "bytes"))
        else:
            assert path.name == "NASDAQ202109.xlsx" and bound["bytes"] == 916889
        with ZipFile(path) as book:
            strings = ["".join(token.text or "" for token in item.iter(ns + "t"))
                       for item in XML.fromstring(book.read("xl/sharedStrings.xml")).findall(ns + "si")]
            sheet = XML.fromstring(book.read("xl/worksheets/sheet1.xml"))
            values = {(cell.get("r"), strings[int(cell.findtext(ns + "v"))])
                      for cell in sheet.iter(ns + "c") if cell.get("r", "").startswith("A")
                      and cell.get("r", "")[1:].isdigit() and cell.get("t") == "s"}
        assert ("A1", "Issue") in values and len(values) > 3000
        hits = {issue: sorted(cell for cell, value in values if value == issue) for issue in SECURITIES}
        checks.append({"url": OFFICIAL_STATS + path.name, "artifact": bound, "symbol_column": "A", "checked_issue_cells": len(values) - 1,
                       "exact_symbol_hits": hits, "scope": "monthly volume statistics by symbol, not the dated listing directory"})
    return {"publisher_page": "https://www.nasdaqtrader.com/trader.aspx?ID=marketsharedaily", "reports": checks,
            "historical_listing_request_catalog": "https://data.nasdaq.com/databases/NDL",
            "source_role": "Independent observations of the exchange's monthly volume scope. A missing symbol does not prove off-exchange status.",
            "http_archive_receipt": prior.pin(http_path)}


def trace_eligibility(receipt):
    native = receipt["inputs"]["eligibility"]
    assert Path(native["path"]) == V2 / "derived/monthly_eligibility_native.parquet"
    source = V1 / "build_source_map.py"
    builder = V2 / "build_membership_v2.py"
    source_lines = source.read_text().splitlines()
    builder_lines = builder.read_text().splitlines()
    assert any("if evs else r['exchange']" in line for line in source_lines)
    assert any("venue!='NASDAQ'" in line for line in builder_lines)
    assert any("unconditional_current_exchange_backfill=False," in line for line in builder_lines)
    build_spec = spec_from_file_location("_original_membership_interval", builder)
    original_builder = module_from_spec(build_spec)
    build_spec.loader.exec_module(original_builder)
    fields = {"source_master": "security_master_native.csv", "venue_intervals": "exchange_intervals_vendor_reconstruction.csv",
              "paired_events": "paired_historical_events.csv", "life": "listing_life_boundaries.csv", "sic": "sic_intervals_vendor_reconstruction.csv"}
    tables = {}
    sources = {}
    for label, name in fields.items():
        path = V1 / "derived" / name
        sources[label] = prior.pin(path)
        with path.open() as stream:
            tables[label] = [r for r in csv.DictReader(stream) if r["ticker"] in SECURITIES]
    originals = pool.group_table(native, [("permaticker", "in", sorted(SECURITIES.values())),
                                          ("score_month", "in", [int(m) for m in prior.SCOPE])], None)
    assert len(originals) == 9 and len({(r["score_month"], r["permaticker"]) for r in originals}) == 9
    accepted = {}
    for ticker, permanent in SECURITIES.items():
        master, = [r for r in tables["source_master"] if r["ticker"] == ticker]
        interval, = [r for r in tables["venue_intervals"] if r["ticker"] == ticker]
        life, = [r for r in tables["life"] if r["ticker"] == ticker]
        assert master["security_id"] == interval["security_id"] == f"SHARADAR:{permanent}"
        assert master["exchange"] == interval["exchange"] == "NASDAQ"
        assert interval["start_date"] == life["initiated_dates"] == master["firstpricedate"] == "1997-12-31"
        assert not interval["end_date_inclusive"] and not life["listed_dates"]
        assert interval["left_boundary_basis"] == "LEFT_CENSORED_COVERAGE_NO_LISTED_EVENT"
        pairs = [r for r in tables["paired_events"] if r["ticker"] == ticker]
        assert not any(r["event_family"] == "exchange" for r in pairs)
        events, event_source = prior.vendor_rows("actions", ["ticker", "date", "action", "contraticker", "contraname"],
                                                 [("ticker", "==", ticker)])
        assert not any(r["action"] in {"exchangefrom", "exchangeto"} for r in events)
        sic = sorted([r for r in tables["sic"] if r["ticker"] == ticker], key=lambda r: r["start_date"])
        observed = sorted([r for r in originals if r["permaticker"] == permanent], key=lambda r: r["score_month"])
        for row in observed:
            day = row["eligibility_asof_session"]
            assert original_builder.state([interval], day, "end_date_inclusive") == interval
            assert original_builder.code(original_builder.state(sic, day, "end_date_exclusive")["sic_code"]) == row["sic_reconstructed"]
            assert row["sic_reconstructed"] != "6798" and row["category_snapshot"] == "Domestic Common Stock"
            assert row["eligible"] and not row["eligibility_unknown"] and row["has_exact_month_end_price"]
            assert row["eligibility_reason"] == "ELIGIBLE_VENDOR_RECONSTRUCTION"
            assert row["exchange_reconstructed"] == "NASDAQ" and not row["venue_has_paired_history_events"]
            assert row["venue_evidence_basis"] == "LAST_LISTED_METADATA_PLUS_NO_OMITTED_EVENTS_ASSUMPTION"
            assert not row["unconditional_current_exchange_backfill"] and not row["label_availability_filters_membership"]
        accepted[ticker] = {"security_id": f"SHARADAR:{permanent}", "vendor_master": master, "chosen_open_venue_interval": interval,
                            "vendor_life": life, "vendor_events": events, "vendor_event_source": event_source,
                            "paired_events_in_input": pairs, "native_02_monthly_rows": observed}
    return {"native_02_membership": native, "scope_as_of": [r["eligibility_asof_session"] for r in accepted["IBAL"]["native_02_monthly_rows"]],
            "targets": accepted, "sources": sources, "native_venue_builder": prior.pin(source),
            "native_02_eligibility_builder": prior.pin(builder), "index_membership_used_for_admission": False,
            "defect_scope": "The originally published last-listed venue with no paired event was admitted as NASDAQ. This is a conditional venue backfill with no independent dated evidence for these nine records, despite the generic unconditional flag being false."}


def remove_controls(packet, actual_inspection_at=None):
    changed = deepcopy(packet)
    version = "20261209-original-04-private-venue-coverage-only"
    changed.update(benchmark_id="window44-three-venue-conflicts-coverage-only", version=version,
                   source="Counterfactual changed membership only. Original per-member returns and cent allocations were not rerun. Prohibited as a return report.")
    for period in changed["periods"]:
        membership = period["eligibility"]
        assert PERMANENT <= set(membership["members"])
        membership["members"] = [member for member in membership["members"] if member not in PERMANENT]
        membership["snapshot_id"] = version + "-" + period["start_at"][:10]
        if actual_inspection_at:
            membership["available_at"] = actual_inspection_at
        for symbol in PERMANENT:
            assert period["member_gross_returns"].pop(symbol) is None
    return changed


def original_04_trace(window, original_formal, isolated, current, now):
    pair, = [r for r in pool.load_json(window["original_matrix"]) if r["order"] == 44]
    market = pool.load_json(pair["market_input"])["benchmark_04_input"]
    targets_ref = window["exact_original_accounts_and_positions"]["exact_original_targets"]
    targets = pool.load_json(targets_ref)
    assert len(targets) == 6
    selected = {f"{item['receipt']['factor_id']}.{item['receipt']['period_id']}": {
        r["security_id"] for r in item["envelope"]["target"]["positions"]} for item in targets}
    assert all(not (PERMANENT & symbols) for symbols in selected.values())
    late_packet = remove_controls(isolated, now)
    private_formal, private_isolated = map(remove_controls, (original_formal, isolated))
    strategies = {}
    for factor, strategy in pair["strategies"].items():
        refs = strategy["files"]
        ledger, fixed = [pool.load_json(refs[k]) for k in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == fixed
        assert all(not (PERMANENT & {r["instrument_id"] for r in row["positions"]}) for row in ledger["valuations"])
        assert prior.build_report(ledger, market | {prior.BENCH: isolated}) == pool.load_json(current["original_04"][factor]["isolated_04_report"])
        timely = prior.build_report(ledger, market | {prior.BENCH: private_isolated})
        typed = prior.build_report(ledger, market | {prior.BENCH: late_packet})
        assert timely["benchmarks"][prior.BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        assert typed["benchmarks"][prior.BENCH]["reason"] == "ELIGIBILITY_NOT_POINT_IN_TIME"
        assert timely["valuations"] == typed["valuations"] == fixed["valuations"]
        assert timely["benchmarks"]["market"] == typed["benchmarks"]["market"] == fixed["benchmarks"]["market"]
        periods = {}
        for i, month in enumerate(prior.SCOPE):
            pts = fixed["valuations"][i:i + 2]
            answers = [prior.benchmark_result(prior.BENCH, p | {"periods": [p["periods"][i]]}, ledger, pts)
                       for p in (original_formal, isolated, private_formal, private_isolated)]
            assert all(r["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" for r in answers)
            first, second, third, fourth = (set(r["missing_members"]) for r in answers)
            assert third == first - PERMANENT and fourth == second - PERMANENT
            original_members = len(original_formal["periods"][i]["eligibility"]["members"])
            private_members = len(private_formal["periods"][i]["eligibility"]["members"])
            assert private_members == original_members - 3
            periods[month] = {"formal_members": original_members, "private_removed_case_members": private_members,
                              "formal_missing": len(first), "accepted_isolated_missing": len(second),
                              "private_formal_base_missing": len(third), "private_isolated_base_missing": len(fourth)}
        leaves = {k: sum(item[k] for item in periods.values()) for k in ("formal_missing", "accepted_isolated_missing",
                                                                       "private_formal_base_missing", "private_isolated_base_missing")}
        assert leaves == {"formal_missing": 195, "accepted_isolated_missing": 178,
                          "private_formal_base_missing": 186, "private_isolated_base_missing": 169}
        strategies[factor] = {"periods": periods, "totals": leaves, "frozen_strategy_nav_usd": fixed["closing_nav"],
                              "status_with_inspection_clock": typed["benchmarks"][prior.BENCH]["reason"],
                              "status_with_hypothetical_original_clock": timely["benchmarks"][prior.BENCH]["reason"],
                              "target_intersections_for_existing_02": 0, "held_intersections_for_existing_03": 0}
    return {"target_snapshot_read": targets_ref, "native_04_replay": strategies,
            "counterfactual_only": "Three securities removed from membership while retaining old returns only to count remaining evidence gaps. Changing a real denominator requires rescaling all slot allocation/fees and rescreening the applicable original 02 ranking before 03 and 04 can be reaccepted."}


def run(out):
    conflict_ref, volume_ref = prior.pin(VENUE_REVIEW), prior.pin(VOLUME_119)
    assert conflict_ref["sha256"] == VENUE_SHA and volume_ref["sha256"] == VOLUME_SHA
    conflict, volume = prior.read(VENUE_REVIEW), prior.read(VOLUME_119)
    window = pool.load_json(volume["original_window"])
    current = pool.load_json(volume["latest_178_baseline"])
    isolated = pool.load_json(current["isolated_benchmark"])
    formal = pool.load_json(window["exact_same_pool_benchmark_input"])
    before = [prior.pin(Path(ref["path"])) for ref in (window["exact_same_pool_benchmark_input"], current["isolated_benchmark"])]
    receipt = pool.load_json({"path": str(LANES / "selection/wave20/run/execution_receipt.json"),
                              "sha256": "0c07830b30579b0ff76dcc5810867705c1439f375e0c84c123bb9c8dfe251168"})
    trace = trace_eligibility(receipt)
    assert trace["scope_as_of"] == ["2021-08-31", "2021-09-30", "2021-10-29"]
    public = public_volume_scopes()
    flags = conflict["affected_frozen_rows"]
    assert len({(row["security_id"], row["date"]) for row in flags}) == len(flags) == 12
    assert {row["security_id"] for row in flags} == PERMANENT
    out_days = sorted({row["date"] for row in flags})
    requests = out / "DATED_VENUE_EVIDENCE_REQUEST.csv"
    with requests.open("x", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(("date", "symbol", "permanent_id", "common_cusip", "scope", "required_document"))
        for symbol in SECURITIES:
            facts = conflict["evidence"][symbol]
            for scope, days in (("closing_02_membership", trace["scope_as_of"]), ("opening_04_endpoint", out_days)):
                for day in days:
                    writer.writerow((day, symbol, facts["security_id"], facts.get("cusip", facts.get("cusip_vendor_only")), scope,
                                     "Effective Nasdaq primary listing state or complete authoritative no-listing record, plus dated OTC security master/CUSIP, effective clock, archival coverage and authorized use. No assumption from monthly absence."))
    now = datetime.now(timezone.utc).isoformat()
    checked = original_04_trace(window, formal, isolated, current, now)
    assert before == [prior.pin(Path(ref["path"])) for ref in before]
    return {"status": "ORIGINAL_02_CONDITIONAL_VENUE_BACKFILL_CONFIRMED_PRIVATE_04_COVERAGE_ONLY",
            "window": 44, "observed_at_utc": now, "venue_conflict_receipt": conflict_ref, "opening_119_archive": volume_ref,
            "native_02_trace": trace, "issuer_and_regulator_source_additions": OTC_SOURCES,
            "nasdaq_public_volume_statistic_readback": public, "dynamic_current_listing_directory_used": False,
            "historical_daily_authoritative_master_retrieved": False, "request_csv": prior.pin(requests),
            "opening_endpoint_count_on_hold": 12, "formal_qualification_rows_changed": 0,
            "formal_missing": 195, "accepted_isolated_missing": 178, "formal_returns_added": 0, "strict_full_same_pool_return": None,
            "native_04": checked, "official_inputs_rechecked": before}


if __name__ == "__main__":
    label, = sys.argv[1:]
    out = HERE / label
    assert out.parent == HERE and label.startswith("run-")
    out.mkdir()
    print(json.dumps(prior.save(out / "RESULT.json", run(out)), ensure_ascii=False))
