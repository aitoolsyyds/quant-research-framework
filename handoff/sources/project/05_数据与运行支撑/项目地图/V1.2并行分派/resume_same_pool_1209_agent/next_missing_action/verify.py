"""Record the next Window 44 rights gaps and replay their original 04 refusal."""
from collections import Counter
import csv
from datetime import date, datetime, timezone
from decimal import Decimal
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from typing import NamedTuple
from xml.etree import ElementTree
from zipfile import ZipFile


HERE = Path(__file__).resolve().parent
PREDECESSOR = HERE.parent / "sic1_inov2/run-moderator-001/RESULT.json"
PREDECESSOR_SHA = "6f47906772d08afa9067c6613ff8468909bf565e24ac0f22de7c6ff6ae0ddd7d"
spec = spec_from_file_location("_window44_original", HERE.parent / "verify.py")
cnbka = module_from_spec(spec)
spec.loader.exec_module(cnbka)
prior, pool = cnbka.prior, cnbka.pool


class Case(NamedTuple):
    month: str
    perm: int
    symbol: str
    cik: str
    form25: str
    form25_class: str
    form8k: str
    document: str
    event: str
    vendor_event: str
    vendor_face: str
    common_price_counts: dict

    @property
    def security(self):
        return f"SHARADAR:{self.perm}"


CASES = (
    Case("202110", 124309, "TRIL1", "0001616212", "0001354457-21-001345", "Common Shares",
         "0001104659-21-140375", "tm2133223d1_8k.htm", "2021-11-17", "2021-11-16", "18.50", {"": 1, "0": 1}),
    Case("202108", 192600, "SHSP", "0001506439", "0001354457-21-001002", "Common Stock",
         "0001654954-21-009642", "shsp_8k.htm", "2021-09-01", "2021-09-01", "17.10", {"": 10}),
)


def local_case(case, seat, quote_ref, archive, form25_manifest):
    assert seat["frozen_label_status"] == "action_unresolved" and seat["entry_model_status"] == "MODELED_ENTRY_PASSES"
    assert seat["exit_proof"] == "NO_FROZEN_EXACT_OPEN_ROW"
    enter, exit_ = (date.fromisoformat(seat[k][:10]) for k in ("entry_at", "exit_at"))
    assert enter <= date.fromisoformat(case.vendor_event) <= date.fromisoformat(case.event) < exit_

    identity_rows, identity_ref = prior.vendor_rows("tickers", ["ticker", "permaticker", "category", "cusips", "secfilings", "currency", "exchange", "relatedtickers"],
                                                     [("table", "==", "stocks"), ("ticker", "==", case.symbol)])
    identity, = identity_rows
    assert identity["permaticker"] == str(case.perm) and identity["secfilings"].endswith("CIK=" + case.cik)
    assert identity["currency"] == "USD" and identity["exchange"] == seat["exchange_at_decision"] == "NASDAQ"

    fields = ["ticker", "date", "open", "volume", "zero_volume", "field_issue_mask"]
    quote, = pool.group_table(quote_ref, [("permaticker", "==", case.perm), ("date", "in", [enter, exit_])], fields)
    assert quote["date"] == enter and quote["ticker"] == case.symbol and pool.open_status(quote) == "POSITIVE_FROZEN_DAILY_OPEN"
    vendor_price_rows, stock_ref = prior.vendor_rows("stocks", ["ticker", "date", "open", "volume", "close", "closeunadj"],
                                                      [("ticker", "==", case.symbol), ("date", "in", [str(enter), str(exit_)])])
    price, = vendor_price_rows
    assert price["date"] == str(enter) and price["close"] == price["closeunadj"]
    assert Decimal(price["open"]) == Decimal(str(quote["open"])) == Decimal(seat["entry_open"])
    assert Decimal(price["volume"]) == Decimal(str(quote["volume"])) == Decimal(seat["entry_daily_volume"]) > 0

    actions = pool.pq.read_table(cnbka.previous.ACTIONS, filters=[("permaticker", "==", case.perm), ("date", ">=", str(enter)),
                                                                ("date", "<=", str(exit_))],
                                 use_threads=False, pre_buffer=False).to_pylist()
    cash, = [r for r in actions if r["action"] == "acquisitioncash"]
    assert (cash["ticker"], cash["date"], cash["source_unit_mode"], Decimal(cash["value"])) == (
        case.symbol, case.vendor_event, "USD_PER_EVENT_NOMINAL_TARGET_SHARE", Decimal(case.vendor_face))
    removal = cnbka.archive_filing(archive, case.cik, case.form25)
    completion = cnbka.archive_filing(archive, case.cik, case.form8k)
    assert removal["form"] == "25-NSE" and removal["filingDate"] == case.event
    assert completion["form"] == "8-K" and completion["reportDate"] == case.event
    assert "2.01" in completion["items"].split(",") and completion["primaryDocument"] == case.document
    assert all(prior.instant(seat["entry_at"]) < prior.instant(filing["acceptanceDateTime"]) < prior.instant(seat["exit_at"])
               for filing in (removal, completion))

    collection, = [item for item in form25_manifest if item["accession"] == case.form25 and item["status"] == "downloaded"]
    form_path = cnbka.previous.handoff.FREE / f"raw/form25/{case.form25}.xml"
    pinned_form = prior.pin(form_path)
    assert all(pinned_form[k] == collection[k] for k in ("path", "bytes", "sha256"))
    assert collection["acceptance_at_utc"] == removal["acceptanceDateTime"]
    assert collection["license_status"] == "SEC_public_information_with_attribution"
    form = ElementTree.parse(form_path)
    assert form.findtext("descriptionClassSecurity") == case.form25_class
    assert form.findtext("issuer/cik") == case.cik and form.findtext("exchange/cik") == "0001354457"
    assert form.findtext("signatureData/signatureDate") == case.event

    filings, insider_ref = prior.vendor_rows(
        "insiders", ["ticker", "date", "formtype", "transactiondate", "transactioncode", "transactionshares", "transactionpricepershare",
                     "transactionvalue", "securitytitle"],
        [("ticker", "==", case.symbol), ("transactiondate", "==", case.event), ("securityadcode", "==", "ND"),
         ("sharesownedfollowingtransaction", "==", "0"), ("securitytitle", "==", "Com")])
    observed = Counter(row["transactionpricepershare"] for row in filings)
    actual_disposals = [row for row in filings if Decimal(row["transactionshares"]) < 0]
    assert observed == case.common_price_counts
    assert all(row["transactionvalue"] in {"", "0"} and row["formtype"] == "4" and row["transactioncode"] == "D" for row in filings)

    reasons = ["NO_INDEPENDENT_COMMON_SHARE_PRICE_OR_COMPLETE_CONSIDERATION_TERMS"]
    minimum = ["Collect the exact issuer 8-K Item 2.01 and any incorporated arrangement agreement/exhibit needed to establish "
               "the full USD consideration, class match, amendments and exceptions, with original bytes, digest and receipt time."]
    if enter == date.fromisoformat(case.vendor_event):
        reasons.append("SAME_SESSION_LEGAL_EFFECTIVE_TIME_AND_RIGHT_AT_OPEN_UNPROVEN")
        minimum.append("Bind the legal effective time and the original 13:30:00 UTC Nasdaq opening status/print. "
                       "Require evidence that the frozen entry preceded legal conversion and acquired the cash entitlement.")
    return {"status": "WITHHELD_FROM_ISOLATED_RETURNS", "month": case.month, "security_id": case.security,
            "identity": identity, "seat": seat, "positive_frozen_entry_matches_vendor": price, "end_open_observed": False,
            "window_vendor_actions": actions, "vendor_cash_is_uncorroborated_usd_per_share": case.vendor_face,
            "terminal_common_form4_rows": len(filings), "negative_share_dispositions": len(actual_disposals),
            "form4_price_field_counts": dict(observed), "filing_dates": sorted({r["date"] for r in filings}),
            "source_refs": [identity_ref, stock_ref, insider_ref], "issuer_8k_index": completion,
            "issuer_8k_body_exact_request": {"cik": case.cik, "accession": case.form8k, "document": case.document,
                                              "url": f"https://www.sec.gov/Archives/edgar/data/{int(case.cik)}/{case.form8k.replace('-', '')}/{case.document}"},
            "form25": removal | {"class": case.form25_class, "original_xml": pinned_form,
                                 "project_received_at": collection["downloaded_at_utc"], "license": collection["license_status"]},
            "archived_body_used": False, "historical_project_receipt_observed": False, "account_cash_receipt_observed": False,
            "reasons": reasons, "minimum_next_evidence": minimum}


def check_alternative_raw_opens(seats, packet):
    raw = cnbka.previous.handoff.FREE / "raw/kibot/raw"
    checks = {}
    for month, period in zip(prior.SCOPE, packet["periods"], strict=True):
        targets = [row for row in seats[month]["unresolved"] if row["frozen_label_status"] == "valid"
                   and period["member_gross_returns"][row["security_id"]] is None]
        seen = 0
        positives = []
        for row in targets:
            source = raw / f"{row['membership_ticker']}.csv"
            if not source.is_file():
                continue
            seen += 1
            dates = {date.fromisoformat(row[k][:10]).strftime("%m/%d/%Y") for k in ("entry_at", "exit_at")}
            with source.open() as stream:
                quotes = [cells for cells in csv.reader(stream) if len(cells) == 6 and cells[0] in dates]
            if len(quotes) == 2 and {cells[0] for cells in quotes} == dates and all(
                Decimal(cells[1]) > 0 and Decimal(cells[5]) > 0 for cells in quotes
            ):
                positives.append(row["security_id"])
        checks[month] = {"frozen_valid_label_unresolved_seats": len(targets), "exact_ticker_raw_files_present": seen,
                         "positive_two_endpoint_price_and_volume_candidates": positives}
    assert all(not row["positive_two_endpoint_price_and_volume_candidates"] for row in checks.values())
    return checks


def run(out):
    predecessor = prior.pin(PREDECESSOR)
    assert predecessor["sha256"] == PREDECESSOR_SHA
    previous = prior.read(PREDECESSOR)
    pool.check_ref(previous["official_04_code"])
    original = pool.load_json(previous["original_window"])
    pool.check_ref(original["license"])
    seats = pool.load_json(original["full_pool_refusal_and_seats"])
    isolated = pool.load_json(previous["isolated_benchmark"])
    formal = pool.load_json(original["exact_same_pool_benchmark_input"])
    assert isolated["periods"][1]["member_gross_returns"]["SHARADAR:115860"] == "0.03084000000000000000000000000"
    assert isolated["periods"][2]["member_gross_returns"]["SHARADAR:187906"] == isolated["periods"][2]["member_gross_returns"]["SHARADAR:198346"] == "0"

    source = cnbka.previous.handoff.SEC
    source_meta = prior.read(source.with_suffix(".zip.meta.json"))
    assert source_meta["status"] == "downloaded" and source_meta["bytes"] == source.stat().st_size
    assert prior.pin(source.with_suffix(".zip.meta.json")) == previous["archive_receipt"]
    manifest = cnbka.previous.handoff.FREE / "form25_manifest.jsonl"
    with manifest.open() as stream:
        items = [json.loads(line) for line in stream if any(case.form25 in line for case in CASES)]
    with ZipFile(source) as archive:
        rejected = [local_case(case, next(r for r in seats[case.month]["unresolved"] if r["security_id"] == case.security),
                               original["raw_05_quotes"], archive, items) for case in CASES]
    alternatives = check_alternative_raw_opens(seats, isolated)

    window, = [row for row in pool.load_json(original["original_matrix"]) if row["order"] == 44]
    market = pool.load_json(window["market_input"])["benchmark_04_input"]
    reports = {}
    for strategy, run in window["strategies"].items():
        refs = run["files"]
        ledger, stored = [pool.load_json(refs[name]) for name in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == stored
        report = prior.build_report(ledger, market | {prior.BENCH: isolated})
        assert report == pool.load_json(previous["native_04"][strategy]["isolated_report"])
        assert report["benchmarks"][prior.BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        per_month = {}
        for i, month in enumerate(prior.SCOPE):
            points = stored["valuations"][i:i + 2]
            results = [prior.benchmark_result(prior.BENCH, packet | {"periods": [packet["periods"][i]]}, ledger, points)
                       for packet in (formal, isolated)]
            assert all(row["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" for row in results)
            official, current = [set(row["missing_members"]) for row in results]
            refused = {case.security for case in CASES if case.month == month}
            assert refused <= official & current
            assert len(official) == original["unknown_pool_slots"][month]
            assert len(current) == previous["native_04"][strategy]["periods"][month]["isolated_after"]
            per_month[month] = {"formal_missing": len(official), "isolated_missing": len(current),
                                "targeted_members_explicitly_refused": sorted(refused), "native_reason": results[1]["reason"]}
        totals = {key: sum(row[key] for row in per_month.values()) for key in ("formal_missing", "isolated_missing")}
        assert totals == {"formal_missing": 195, "isolated_missing": 185}
        reports[strategy] = {"periods": per_month, "totals": totals,
                             "original_04_readback": prior.save(out / f"{strategy}_04_READBACK.json", report)}
    return {"status": "TWO_PRECISE_SOURCE_GAPS_ORIGINAL_04_REFUSAL_REPLAYED", "observed_at_utc": datetime.now(timezone.utc).isoformat(),
            "predecessor": predecessor, "original_04_code": previous["official_04_code"], "archive_receipt": previous["archive_receipt"],
            "form25_manifest": prior.pin(manifest), "rejected_cases": rejected, "local_raw_alternative_price_screen": alternatives,
            "original_04": reports, "retained_isolated_packet": previous["isolated_benchmark"],
            "formal_missing": 195, "isolated_missing_before": 185, "isolated_missing_after": 185,
            "isolated_rows_added": 0, "formal_rows_added": 0, "strict_same_pool_return": None}


if __name__ == "__main__":
    label, = sys.argv[1:]
    out = HERE / label
    assert out.parent == HERE and label.startswith("run-")
    out.mkdir()
    print(json.dumps(prior.save(out / "RESULT.json", run(out)), ensure_ascii=False))
