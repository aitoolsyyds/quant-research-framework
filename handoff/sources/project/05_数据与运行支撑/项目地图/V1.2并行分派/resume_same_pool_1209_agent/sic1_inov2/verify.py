"""Replay SIC1 and INOV2 Class A cash evidence against the accepted CNBKA overlay."""
from copy import deepcopy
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
CNBKA_RECEIPT = HERE.parent / "run-moderator-001/RESULT.json"
CNBKA_SHA = "1d9df97994fa3dd37d547f07fcf2efda8c9acc0501ad44ed8525e0c63b5d282a"
HANDOFF = HERE.parents[1] / "business_resume_1209_agent/窗口44_留档.md"
HANDOFF_SHA = "905c314cbe6b200b9b4e5a3069d4278f9572fd5852b4b7cc1c4b03af1afbe9fc"
spec = spec_from_file_location("_window44_cnbka", HERE.parent / "verify.py")
cnbka = module_from_spec(spec)
spec.loader.exec_module(cnbka)
prior, pool = cnbka.prior, cnbka.pool


class Case(NamedTuple):
    month: str
    perm: int
    symbol: str
    exchange_symbol: str
    cusip: str
    cik: str
    vendor_event: str
    sec_event: str
    form25: str
    form8k: str
    face: str
    class_b_rows: int

    @property
    def security(self):
        return f"SHARADAR:{self.perm}"


CASES = (
    Case("202109", 115860, "SIC1", "SIC", "816120307", "0001723866", "2021-10-20", "2021-10-21",
         "0001354457-21-001199", "0001140361-21-035056", "14.50", 0),
    Case("202110", 187906, "INOV2", "INOV", "45781D101", "0001619954", "2021-11-23", "2021-11-24",
         "0001354457-21-001376", "0001193125-21-339663", "41.00", 4),
)


def explain_regulatory(case, seat, archive, manifest):
    removal = cnbka.archive_filing(archive, case.cik, case.form25)
    completion = cnbka.archive_filing(archive, case.cik, case.form8k)
    assert removal["form"] == "25-NSE" and removal["filingDate"] == case.sec_event
    assert completion["form"] == "8-K" and completion["reportDate"] == case.sec_event
    assert "2.01" in completion["items"].split(",")
    for filing in (removal, completion):
        accepted = prior.instant(filing["acceptanceDateTime"])
        assert prior.instant(seat["entry_at"]) < accepted < prior.instant(seat["exit_at"])

    item, = [row for row in manifest if row["accession"] == case.form25 and row["status"] == "downloaded"]
    assert item["license_status"] == "SEC_public_information_with_attribution"
    assert item["acceptance_at_utc"] == removal["acceptanceDateTime"]
    xml = cnbka.previous.handoff.FREE / f"raw/form25/{case.form25}.xml"
    original_form = prior.pin(xml)
    assert all(original_form[key] == item[key] for key in ("path", "bytes", "sha256"))
    form = ElementTree.parse(xml)
    assert form.findtext("descriptionClassSecurity") == "Class A Common Stock"
    assert form.findtext("issuer/cik") == case.cik and form.findtext("exchange/cik") == "0001354457"
    assert form.findtext("signatureData/signatureDate") == case.sec_event
    return {"completion_8k_submission_index": completion, "completion_body_observed_locally": False,
            "form25": removal | {"document": original_form, "class": "Class A Common Stock",
                                 "project_receipt_at_utc": item["downloaded_at_utc"], "license": item["license_status"]}}


def verify_slot(case, seat, quote_ref, archive, manifest):
    entry, exit_ = (date.fromisoformat(seat[key][:10]) for key in ("entry_at", "exit_at"))
    assert entry < date.fromisoformat(case.vendor_event) < date.fromisoformat(case.sec_event) < exit_
    assert (seat["security_id"], seat["membership_ticker"], seat["entry_quote_ticker"], seat["last_trade_exit_date"]) == (
        case.security, case.symbol, case.symbol, case.vendor_event)
    assert (seat["frozen_label_status"], seat["entry_model_status"], seat["entry_proof"], seat["exit_proof"]) == (
        "action_unresolved", "MODELED_ENTRY_PASSES", "POSITIVE_FROZEN_DAILY_OPEN", "NO_FROZEN_EXACT_OPEN_ROW")

    identities, identity_ref = prior.vendor_rows(
        "tickers", ["ticker", "permaticker", "category", "cusips", "secfilings", "currency", "exchange", "relatedtickers"],
        [("table", "==", "stocks"), ("ticker", "==", case.symbol)])
    identity, = identities
    assert (identity["permaticker"], identity["cusips"], identity["currency"], identity["exchange"],
            identity["category"], identity["relatedtickers"]) == (
        str(case.perm), case.cusip, "USD", "NASDAQ", "Domestic Common Stock", case.exchange_symbol)
    assert identity["secfilings"].endswith("CIK=" + case.cik)
    assert (identity["exchange"], identity["category"]) == (seat["exchange_at_decision"], seat["category_snapshot"])

    actions = pool.pq.read_table(cnbka.previous.ACTIONS, filters=[("permaticker", "==", case.perm), ("date", ">=", str(entry))],
                                 use_threads=False, pre_buffer=False).to_pylist()
    assert not any(row["action"] in {"split", "adrratiosplit", "splitdividend", "stockdividend"} for row in actions)
    active = [row for row in actions if row["date"] <= str(exit_)]
    assert {row["action"] for row in active} == {"tickerchangeto", "tickerchangefrom", "acquisitioncash", "acquisitionby", "delisted"}
    assert all(row["ticker"] == case.symbol and row["date"] == case.vendor_event
               and not row["known_additional_rights_exception"] for row in active)
    assert {(row["action"], row["contraticker"]) for row in active if row["action"].startswith("tickerchange")} == {
        ("tickerchangefrom", case.exchange_symbol), ("tickerchangeto", case.symbol)}
    cash, = [row for row in active if row["action"] == "acquisitioncash"]
    face = Decimal(case.face)
    assert (cash["source_unit_mode"], cash["official_unittype"], Decimal(cash["value"])) == (
        "USD_PER_EVENT_NOMINAL_TARGET_SHARE", "USD/share", face)

    insider_rows, insider_ref = prior.vendor_rows(
        "insiders", ["ticker", "date", "formtype", "transactiondate", "transactioncode", "transactionshares",
                     "transactionpricepershare", "securitytitle", "ownername"],
        [("ticker", "in", [case.symbol, case.exchange_symbol]), ("transactiondate", "==", case.sec_event),
         ("securityadcode", "==", "ND"), ("sharesownedfollowingtransaction", "==", "0")])
    exact = [row for row in insider_rows if row["securitytitle"] == "ClA"]
    assert len(exact) == 10 and len({row["ownername"] for row in exact}) == 9
    assert all(row["ticker"] == case.symbol and row["ownername"] and row["formtype"] == "4" and row["transactioncode"] == "D"
               and Decimal(row["transactionshares"]) < 0 and Decimal(row["transactionpricepershare"]) == face
               and prior.instant(seat["entry_at"]) < prior.instant(row["date"] + "T23:59:59Z") < prior.instant(seat["exit_at"])
               for row in exact)
    excluded = [row for row in insider_rows if row["securitytitle"] != "ClA"]
    assert len(excluded) == case.class_b_rows and all(row["securitytitle"] == "ClB" for row in excluded)

    snapshot, = pool.group_table(quote_ref, [("permaticker", "==", case.perm), ("date", "in", [entry, exit_])],
                                 ["ticker", "date", "open", "volume", "zero_volume", "field_issue_mask"])
    assert snapshot["date"] == entry and snapshot["ticker"] == case.symbol
    assert pool.open_status(snapshot) == "POSITIVE_FROZEN_DAILY_OPEN"
    vendor_rows, quote_source = prior.vendor_rows(
        "stocks", ["ticker", "date", "open", "volume", "close", "closeunadj"],
        [("ticker", "in", [case.symbol, case.exchange_symbol]), ("date", "in", [str(entry), str(exit_)])])
    quote, = vendor_rows
    assert quote["date"] == str(entry) and quote["ticker"] == case.symbol and quote["close"] == quote["closeunadj"]
    price = Decimal(quote["open"])
    assert Decimal(str(snapshot["open"])) == Decimal(seat["entry_open"]) == price
    assert Decimal(str(snapshot["volume"])) == Decimal(seat["entry_daily_volume"]) == Decimal(quote["volume"]) > 0

    start_cash, quantity = Decimal(seat["starting_slot_usd"]), Decimal(seat["modeled_quantity"])
    assert pool.entry_size(price, start_cash) == quantity
    notional = pool.cents(quantity * price)
    fee = pool.cents(notional * pool.RATE)
    remaining = start_cash - notional - fee
    assert remaining == Decimal(seat["residual_cash_after_buy"])
    assert notional == Decimal(seat["buy_notional"]) == Decimal("0.32") and fee == Decimal(seat["buy_fee"]) == 0
    receivable = pool.cents(quantity * face)
    closing = remaining + receivable
    net = (closing - start_cash) / start_cash
    return {"security_id": case.security, "score_month": case.month, "vendor_identity": identity, "frozen_seat": seat,
            "vendor_refs": [identity_ref, insider_ref, quote_source], "scoped_actions": active,
            "original_quote": quote, "vendor_action_date": case.vendor_event, "sec_completion_report_date": case.sec_event,
            "matched_class_a_dispositions": len(exact), "different_form4_reporting_owners": 9,
            "excluded_class_b_rows": len(excluded), "form4_filing_dates": sorted({row["date"] for row in exact}),
            "class_a_cash_per_share_usd": str(face), "modeled_economic_receivable_usd": str(receivable),
            "closing_slot_value_usd": str(closing), "gross_and_net_slot_return_fraction": str(net),
            "regulatory": explain_regulatory(case, seat, archive, manifest),
            "historic_project_receipt_at": None, "account_cash_receipt_at": None,
            "complete_merger_terms_observed_locally": False}


def run(out):
    predecessor, handoff = prior.pin(CNBKA_RECEIPT), prior.pin(HANDOFF)
    assert predecessor["sha256"] == CNBKA_SHA and handoff["sha256"] == HANDOFF_SHA
    cnbka_receipt = prior.read(CNBKA_RECEIPT)
    pool.check_ref(cnbka_receipt["official_04_code"])
    pool.check_ref(cnbka_receipt["case"]["checked_action_table"])
    for receipt in cnbka_receipt["case"]["vendor_receipts"].values():
        pool.check_ref(receipt["artifact"])
    original = pool.load_json(cnbka_receipt["original_window_receipt"])
    seats = pool.load_json(original["full_pool_refusal_and_seats"])
    form25_manifest = cnbka.previous.handoff.FREE / "form25_manifest.jsonl"
    accessions = {case.form25 for case in CASES}
    with form25_manifest.open() as stream:
        manifest = [json.loads(line) for line in stream if any(accession in line for accession in accessions)]
    archive_path = cnbka.previous.handoff.SEC
    assert archive_path.stat().st_size == cnbka_receipt["regulatory_source"]["archive"]["bytes"]
    with ZipFile(archive_path) as archive:
        applied = [verify_slot(case, next(r for r in seats[case.month]["unresolved"] if r["security_id"] == case.security),
                               original["raw_05_quotes"], archive, manifest) for case in CASES]
    assert Decimal(applied[0]["gross_and_net_slot_return_fraction"]) == Decimal("0.03084000000000000000000000000")
    assert Decimal(applied[1]["gross_and_net_slot_return_fraction"]) == 0

    before = pool.load_json(cnbka_receipt["isolated_benchmark"])
    formal = pool.load_json(original["exact_same_pool_benchmark_input"])
    after = deepcopy(before)
    now = datetime.now(timezone.utc).isoformat()
    after.update(benchmark_id="window44-isolated-cnbka-sic1-inov2-cash-rights",
                 version="window44-cnbka-sic1-inov2-v1", source=before["source"] + "; SIC1 and INOV2 Class A cash economics")
    for row in applied:
        period = after["periods"][prior.SCOPE.index(row["score_month"])]
        assert period["member_gross_returns"][row["security_id"]] is None
        assert prior.instant(now) >= prior.instant(period["available_at"])
        period["member_gross_returns"][row["security_id"]] = row["gross_and_net_slot_return_fraction"]
        period["available_at"] = now
    assert after["periods"][2]["member_gross_returns"][cnbka.SECURITY] == before["periods"][2]["member_gross_returns"][cnbka.SECURITY] == "0"
    window, = [row for row in pool.load_json(original["original_matrix"]) if row["order"] == 44]
    market = pool.load_json(window["market_input"])["benchmark_04_input"]
    reports = {}
    for strategy, run in window["strategies"].items():
        refs = run["files"]
        ledger, official = [pool.load_json(refs[name]) for name in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == official
        report = prior.build_report(ledger, market | {prior.BENCH: after})
        assert report["benchmarks"]["market"] == official["benchmarks"]["market"]
        assert all(report[key] == official[key] for key in official if key not in {"report_id", "benchmark_input_sha256", "benchmarks"})
        assert report["benchmarks"][prior.BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        counts = {}
        for i, month in enumerate(prior.SCOPE):
            expected = {case.security for case in CASES if case.month == month}
            old, new = before["periods"][i], after["periods"][i]
            assert old["eligibility"] == new["eligibility"] == formal["periods"][i]["eligibility"]
            assert old["cost_fraction"] == new["cost_fraction"] == formal["periods"][i]["cost_fraction"] is None
            assert set(old["member_gross_returns"]) == set(new["member_gross_returns"])
            changed = {key for key, value in old["member_gross_returns"].items() if value != new["member_gross_returns"][key]}
            assert changed == expected
            points = official["valuations"][i:i + 2]
            formal_check, before_check, after_check = [prior.benchmark_result(prior.BENCH, packet | {
                "periods": [packet["periods"][i]]}, ledger, points) for packet in (formal, before, after)]
            assert all(check["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" for check in (formal_check, before_check, after_check))
            formal_set, before_set, after_set = [set(check["missing_members"]) for check in (formal_check, before_check, after_check)]
            assert len(formal_set) == original["unknown_pool_slots"][month] and expected <= formal_set
            assert len(before_set) == cnbka_receipt["native_04"][strategy]["periods"][month]["isolated_after"]
            assert after_set == before_set - expected
            counts[month] = {"formal_missing": len(formal_set), "isolated_before": len(before_set), "isolated_after": len(after_set),
                             "removed_only": sorted(expected), "native_04_verdict": after_check}
        aggregate = {key: sum(row[key] for row in counts.values()) for key in ("formal_missing", "isolated_before", "isolated_after")}
        assert aggregate == {"formal_missing": 195, "isolated_before": 187, "isolated_after": 185}
        reports[strategy] = {"periods": counts, "totals": aggregate, "original_report": refs["04_report.json"],
                             "isolated_report": prior.save(out / f"{strategy}_04_READBACK.json", report)}
    return {"status": "TWO_CLASS_A_CASH_RECEIVABLES_REPLAYED_BY_ORIGINAL_04_ISOLATED", "window": 44,
            "first_overlay_available_at_utc": now, "business_handoff": handoff, "moderator_cnbka_receipt": predecessor,
            "prior_cnbka_return_retained": "0", "original_window": cnbka_receipt["original_window_receipt"],
            "official_04_code": cnbka_receipt["official_04_code"], "cases": applied, "form25_manifest": prior.pin(form25_manifest),
            "original_completed_licence": original["license"], "archive_receipt": cnbka_receipt["regulatory_source"]["archive_receipt"],
            "formal_missing": 195, "formal_rows_added": 0, "strict_same_pool_return": None, "native_04": reports,
            "isolated_benchmark": prior.save(out / "ISOLATED_BENCHMARK.json", after)}


if __name__ == "__main__":
    label, = sys.argv[1:]
    destination = HERE / label
    assert destination.parent == HERE and label.startswith("run-")
    destination.mkdir()
    print(json.dumps(prior.save(destination / "RESULT.json", run(destination)), ensure_ascii=False))
