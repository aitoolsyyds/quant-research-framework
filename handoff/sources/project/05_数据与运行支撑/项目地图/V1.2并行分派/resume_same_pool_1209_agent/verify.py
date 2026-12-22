"""Reconcile one Class A cash consideration against the original Window 44 04 entry."""
from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from xml.etree import ElementTree
from zipfile import ZipFile


HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent / "selection/business_first_pool_batch_next_candidate"
PREVIOUS_RECEIPT = PREVIOUS / "run-moderator-001/RESULT.json"
PREVIOUS_SHA = "d2b7f31f557ab3c37ba4d50b71da59e3d31a18a1e1a1cdf9c5763022fbc7a4f3"
MONTH, SECURITY, SYMBOL = "202110", "SHARADAR:198346", "CNBKA"
EVENT = "2021-11-12"
ISSUER, ACQUIRER = "0000812348", "0001810546"
FORM25, FORM8K = "0001354457-21-001332", "0001628280-21-023175"
SETUP_RELEASE = "7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919"

spec = spec_from_file_location("_resume_window44_previous", PREVIOUS / "verify.py")
previous = module_from_spec(spec)
spec.loader.exec_module(previous)
prior, pool = previous.prior, previous.pool


def archive_filing(wrapper, cik, accession):
    member = f"CIK{cik}.json"
    source = wrapper.read(member)
    company = json.loads(source)
    assert int(company["cik"]) == int(cik)
    filings = company["filings"]["recent"]
    i = filings["accessionNumber"].index(accession)
    fields = ("form", "items", "reportDate", "filingDate", "acceptanceDateTime", "primaryDocument")
    return {key: filings[key][i] for key in fields} | {
        "accession": accession, "source_member": member, "member_sha256": sha256(source).hexdigest(),
        "member_crc32": f"{wrapper.getinfo(member).CRC:08x}", "entity": company["name"], "cik": cik,
    }


def read_regulatory_evidence(seat):
    sec = previous.handoff.SEC
    sec_meta = sec.with_suffix(".zip.meta.json")
    bulk = prior.read(sec_meta)
    assert bulk["status"] == "downloaded"
    archive = prior.pin(sec)
    assert (archive["sha256"], archive["bytes"]) == (bulk["sha256"], bulk["bytes"])
    with ZipFile(sec) as wrapper:
        removal = archive_filing(wrapper, ISSUER, FORM25)
        completion = archive_filing(wrapper, ACQUIRER, FORM8K)
    assert removal["form"] == "25-NSE" and removal["filingDate"] == EVENT
    assert completion["form"] == "8-K" and completion["reportDate"] == EVENT
    assert "2.01" in completion["items"].split(",")
    for entry in (removal, completion):
        assert prior.instant(seat["entry_at"]) < prior.instant(entry["acceptanceDateTime"]) < prior.instant(seat["exit_at"])

    root = previous.handoff.FREE
    form25_manifest = root / "form25_manifest.jsonl"
    with form25_manifest.open() as stream:
        receipt, = [row for line in stream if FORM25 in line for row in [json.loads(line)]
                    if row["accession"] == FORM25 and row["status"] == "downloaded"]
    raw25 = root / f"raw/form25/{FORM25}.xml"
    source25 = prior.pin(raw25)
    assert all(source25[key] == receipt[key] for key in ("bytes", "sha256", "path"))
    assert receipt["license_status"] == "SEC_public_information_with_attribution"
    assert receipt["acceptance_at_utc"] == removal["acceptanceDateTime"]
    form = ElementTree.parse(raw25)
    assert form.findtext("descriptionClassSecurity") == "Class A Common Stock"
    assert form.findtext("issuer/cik") == ISSUER and form.findtext("exchange/cik") == "0001354457"
    assert form.findtext("signatureData/signatureDate") == EVENT
    return {
        "archive": archive, "archive_receipt": prior.pin(sec_meta), "archive_received_at": bulk["downloaded_at_utc"],
        "nasdaq_removal": removal | {"class": "Class A Common Stock", "original_xml": source25,
                                    "project_receipt_at": receipt["downloaded_at_utc"], "license": receipt["license_status"],
                                    "collection_manifest": prior.pin(form25_manifest)},
        "acquirer_item_2_01_archive_index": completion,
        "local_acquirer_8k_body_observed": False,
    }


def read_case(seat, quote_ref):
    start, end = (date.fromisoformat(seat[key][:10]) for key in ("entry_at", "exit_at"))
    assert start < date.fromisoformat(EVENT) < end
    assert (seat["security_id"], seat["membership_ticker"], seat["exchange_at_decision"], seat["category_snapshot"]) == (
        SECURITY, SYMBOL, "NASDAQ", "Domestic Common Stock")
    assert seat["frozen_label_status"] == "action_unresolved" and seat["entry_model_status"] == "MODELED_ENTRY_PASSES"
    assert seat["exit_proof"] == "NO_FROZEN_EXACT_OPEN_ROW"
    identifiers, identities_ref = prior.vendor_rows(
        "tickers", ["ticker", "permaticker", "category", "cusips", "secfilings", "currency", "exchange"],
        [("table", "==", "stocks"), ("ticker", "in", [SYMBOL, "EBC"])])
    ids = {row["ticker"]: row for row in identifiers}
    assert len(identifiers) == len(ids) == 2
    assert (ids[SYMBOL]["permaticker"], ids[SYMBOL]["cusips"], ids[SYMBOL]["currency"], ids[SYMBOL]["exchange"]) == (
        "198346", "156432106", "USD", "NASDAQ")
    assert ids[SYMBOL]["secfilings"].endswith("CIK=" + ISSUER) and ids["EBC"]["secfilings"].endswith("CIK=" + ACQUIRER)
    assert ids["EBC"]["permaticker"] == "632387"

    actions = pool.pq.read_table(previous.ACTIONS, filters=[("permaticker", "==", 198346), ("date", ">=", str(start))],
                                 use_threads=False, pre_buffer=False).to_pylist()
    assert not any(row["action"] in {"split", "adrratiosplit", "splitdividend", "stockdividend"} for row in actions)
    window_actions = [row for row in actions if row["date"] <= str(end)]
    assert sorted(row["action"] for row in window_actions) == ["acquisitionby", "acquisitioncash", "delisted"]
    assert all(row["ticker"] == SYMBOL and row["date"] == EVENT and not row["known_additional_rights_exception"]
               for row in window_actions)
    cash, = [row for row in window_actions if row["action"] == "acquisitioncash"]
    assert (cash["contraticker"], cash["contra_permaticker"], cash["official_unittype"], cash["source_unit_mode"]) == (
        "EBC", 632387, "USD/share", "USD_PER_EVENT_NOMINAL_TARGET_SHARE")
    face = Decimal(cash["value"])
    assert face == Decimal("115.28")

    fields = ["ticker", "date", "formtype", "transactiondate", "transactioncode", "transactionshares",
              "transactionpricepershare", "securitytitle", "ownername"]
    dispositions, disposition_ref = prior.vendor_rows(
        "insiders", fields, [("ticker", "==", SYMBOL), ("transactiondate", "==", EVENT),
                             ("securityadcode", "==", "ND"), ("sharesownedfollowingtransaction", "==", "0")])
    exact_class = [row for row in dispositions if row["securitytitle"] == "ClA"]
    assert len(exact_class) == 17
    assert all(row["formtype"] == "4" and row["transactioncode"] == "J" and Decimal(row["transactionshares"]) < 0
               and Decimal(row["transactionpricepershare"]) == face and row["ownername"]
               and prior.instant(row["date"] + "T23:59:59Z") < prior.instant(seat["exit_at"]) for row in exact_class)
    owners = {row["ownername"] for row in exact_class}
    assert len(owners) == 15

    quotes = pool.group_table(quote_ref, [("permaticker", "==", 198346), ("date", "in", [start, end])],
                              ["ticker", "date", "open", "volume", "zero_volume", "field_issue_mask"])
    quote, = quotes
    assert quote["date"] == start and quote["ticker"] == SYMBOL
    assert pool.open_status(quote) == "POSITIVE_FROZEN_DAILY_OPEN"
    vendor_quotes, quote_source = prior.vendor_rows(
        "stocks", ["ticker", "date", "open", "volume", "close", "closeunadj"],
        [("ticker", "==", SYMBOL), ("date", "in", [str(start), str(end)])])
    market, = vendor_quotes
    assert market["date"] == str(start) and market["close"] == market["closeunadj"]
    opening = Decimal(seat["entry_open"])
    assert Decimal(str(quote["open"])) == Decimal(market["open"]) == opening == Decimal("115.26")
    assert Decimal(str(quote["volume"])) == Decimal(market["volume"]) == Decimal(seat["entry_daily_volume"]) == 6538
    budget, quantity = Decimal(seat["starting_slot_usd"]), Decimal(seat["modeled_quantity"])
    assert pool.entry_size(opening, budget) == quantity
    entry_notional = pool.cents(quantity * opening)
    entry_fee = pool.cents(entry_notional * pool.RATE)
    economic_receivable = pool.cents(quantity * face)
    assert entry_notional == Decimal(seat["buy_notional"]) and entry_fee == Decimal(seat["buy_fee"]) == 0
    closing_value = budget - entry_notional - entry_fee + economic_receivable
    one_slot_return = closing_value / budget - 1
    assert closing_value == budget == Decimal("0.32") and one_slot_return == 0

    receipts = {}
    for dataset, ref in (("tickers", identities_ref), ("insiders", disposition_ref), ("stocks", quote_source)):
        path = prior.ROOT / ref["path"]
        actual = prior.pin(path)
        assert actual["sha256"] == ref["archive_sha256_declared_by_source_audit"]
        receipt_path = previous.handoff.VENDOR / f"evidence/{dataset}.json"
        receipts[dataset] = {"artifact": actual, "receipt": prior.pin(receipt_path),
                             "actual_received_at": prior.read(receipt_path)["completed_at"]}
    return {
        "original_seat": seat, "share_class": "Class A Common Stock", "vendor_identifiers": ids,
        "checked_action_table": prior.pin(previous.ACTIONS), "active_actions": window_actions,
        "matched_form4_lines": len(exact_class), "different_form4_reporting_owners": len(owners),
        "other_class_and_unlabeled_rows_excluded": len(dispositions) - len(exact_class),
        "entry_open_usd": str(opening), "entry_daily_volume": market["volume"], "post_merger_exit_quote_present": False,
        "cash_per_nominal_class_a_share_usd": str(face), "modeled_quantity": str(quantity),
        "entry_notional_usd": str(entry_notional), "entry_fee_usd": str(entry_fee),
        "economic_receivable_usd": str(economic_receivable), "closing_slot_value_usd": str(closing_value),
        "gross_and_net_slot_return_fraction": str(one_slot_return), "vendor_receipts": receipts,
        "historic_project_receipt_at": None, "account_cash_receipt_at": None,
    }


def replay(out):
    old_ref = prior.pin(PREVIOUS_RECEIPT)
    assert old_ref["sha256"] == PREVIOUS_SHA
    receipt = prior.read(PREVIOUS_RECEIPT)
    previous_source = pool.load_json(receipt["original_research"])
    original = pool.load_json(previous_source["original_replay"])
    pool.check_ref(original["license"])
    seats = pool.load_json(original["full_pool_refusal_and_seats"])
    seat, = [r for r in seats[MONTH]["unresolved"] if r["security_id"] == SECURITY]
    law = read_regulatory_evidence(seat)
    detail = read_case(seat, original["raw_05_quotes"])

    before = pool.load_json(receipt["private_benchmark"])
    formal = pool.load_json(original["exact_same_pool_benchmark_input"])
    after = deepcopy(before)
    now = datetime.now(timezone.utc).isoformat()
    after.update(benchmark_id="window44-isolated-class-a-cash-receivable",
                 version="window44-cnbka-class-a-cash-v1",
                 source=before["source"] + "; CNBKA Class A cash economics")
    index = prior.SCOPE.index(MONTH)
    assert after["periods"][index]["member_gross_returns"][SECURITY] is None
    after["periods"][index]["member_gross_returns"][SECURITY] = detail["gross_and_net_slot_return_fraction"]
    assert prior.instant(now) >= prior.instant(before["periods"][index]["available_at"])
    after["periods"][index]["available_at"] = now
    matrix, = [r for r in pool.load_json(original["original_matrix"]) if r["order"] == 44]
    market = pool.load_json(matrix["market_input"])["benchmark_04_input"]
    reports = {}
    for factor, strategy in matrix["strategies"].items():
        refs = strategy["files"]
        ledger, official = [pool.load_json(refs[name]) for name in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == official
        report = prior.build_report(ledger, market | {prior.BENCH: after})
        assert report["benchmarks"]["market"] == official["benchmarks"]["market"]
        assert all(report[key] == official[key] for key in official if key not in {
            "report_id", "benchmark_input_sha256", "benchmarks"})
        assert report["benchmarks"][prior.BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        periods = {}
        for i, month in enumerate(prior.SCOPE):
            points = official["valuations"][i:i+2]
            for packet in (formal, before, after):
                period = packet["periods"][i]
                assert period["eligibility"] == before["periods"][i]["eligibility"]
                assert period["cost_fraction"] is None
            verdicts = [prior.benchmark_result(prior.BENCH, packet | {"periods": [packet["periods"][i]]}, ledger, points)
                        for packet in (formal, before, after)]
            assert all(result["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" for result in verdicts)
            formal_missing, old_missing, new_missing = [set(result["missing_members"]) for result in verdicts]
            expected = {SECURITY} if i == index else set()
            assert old_missing - new_missing == expected and not new_missing - old_missing
            assert expected <= formal_missing
            assert len(formal_missing) == original["unknown_pool_slots"][month]
            assert len(old_missing) == receipt["native_04"][factor]["periods"][month]["after"]
            periods[month] = {"formal_missing": len(formal_missing), "isolated_before": len(old_missing),
                              "isolated_after": len(new_missing), "only_removed": sorted(expected),
                              "native_verdict": verdicts[-1]}
        reports[factor] = {"periods": periods, "original_readback": refs["04_report.json"],
                           "isolated_readback": prior.save(out / f"{factor}_04_READBACK.json", report)}
    return {
        "status": "ONE_CLASS_A_CASH_RECEIVABLE_REPLAYED_BY_ORIGINAL_04_ISOLATED", "window": 44,
        "observed_at_utc": now, "previous_moderator_receipt": old_ref, "original_window_receipt": previous_source["original_replay"],
        "official_04_code": prior.pin(Path(sys.modules[prior.build_report.__module__].__file__)),
        "rights_unit_approval": original["license"], "effective_rules_release": SETUP_RELEASE, "effective_rules_revision": 1,
        "case": detail, "regulatory_source": law, "native_04": reports,
        "isolated_benchmark": prior.save(out / "ISOLATED_BENCHMARK.json", after), "isolated_missing_before": 188,
        "isolated_missing_after": 187, "formal_missing": 195, "formal_rows_added": 0, "strict_same_pool_return": None,
        "remaining_for_formal": ["原并购协议或正式交割正文以及完整权利条件", "历史项目首次可用时点", "当期完整席位与成本"],
    }


if __name__ == "__main__":
    label, = sys.argv[1:]
    output = HERE / label
    assert output.parent == HERE and label.startswith("run-")
    output.mkdir()
    print(json.dumps(prior.save(output / "RESULT.json", replay(output)), ensure_ascii=False))
