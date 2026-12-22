"""Replay the successor-open ROIV slot from preserved local market and SEC evidence."""
from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal as D
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from xml.etree import ElementTree
from zipfile import ZipFile
import csv
import json
import sys

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent / "business_first_strict_pool_next_candidate"
TERMINAL = PREVIOUS / "run-001/RESULT.json"
TERMINAL_SHA = "46cb54f6368f3fe1d247c004e45eaee287c3575bf9660a4ec35515b80030c8fa"
spec = spec_from_file_location("_prior_window44_spinoff_verification", PREVIOUS / "verify.py")
prior = module_from_spec(spec)
spec.loader.exec_module(prior)
pool = prior.pool
VENDOR = prior.ARCHIVE
FREE = VENDOR.parent / "纳斯达克免费数据获取_2026-11-30"
SEC = FREE / "raw/submissions.zip"
PERMANENT = "SHARADAR:632367"
MONTH = "202109"
ENTER, EXIT = date(2021, 10, 1), date(2021, 11, 1)


def sec_readback():
    requests = {
        "0001635088": ("0001193125-21-287243", "0001193125-21-288885", "0001354457-21-001105"),
        "0001673481": ("0001354457-21-001247", "0001213900-21-055467", "0001213900-21-056782"),
        "0001655020": ("0001354457-21-001255", "0001104659-21-132999"),
    }
    receipt = prior.read(SEC.with_suffix(".zip.meta.json"))
    assert receipt["bytes"] == SEC.stat().st_size and receipt["status"] == "downloaded"
    facts = {}
    with ZipFile(SEC) as wrapper:
        for cik, accessions in requests.items():
            member = f"CIK{cik}.json"
            metadata = wrapper.getinfo(member)
            raw = wrapper.read(member)
            root = json.loads(raw)
            filings = root["filings"]["recent"]
            fields = ("filingDate", "acceptanceDateTime", "form", "primaryDocument", "items")
            rows = {acc: {field: filings[field][index] for field in fields}
                    for index, acc in enumerate(filings["accessionNumber"]) if acc in accessions}
            assert set(rows) == set(accessions)
            facts[cik] = {"name": root["name"], "issuer_snapshot_tickers": root["tickers"],
                          "archive_member": member, "member_crc32": f"{metadata.CRC:08x}",
                          "member_sha256": sha256(raw).hexdigest(), "filing_metadata": rows}
    return {"archive_receipt": prior.pin(SEC.with_suffix(".zip.meta.json")),
            "archive_declared_sha256": receipt["sha256"], "project_archive_download_at": receipt["downloaded_at_utc"],
            "exact_sec_submissions": facts}


def raw_kibot_roiv():
    manifest = FREE / "price_manifest.jsonl"
    with manifest.open() as stream:
        received, = [r for line in stream if '"symbol": "ROIV"' in line and '"adjustment_mode": "raw"' in line
                     for r in [json.loads(line)] if r["status"] == "downloaded"]
    raw = Path(received["path"])
    bound = prior.pin(raw)
    assert bound["sha256"] == received["sha256"] and bound["bytes"] == received["bytes"]
    assert received["license_status"] == "vendor_license_internal_use_archive_no_redistribution"
    with raw.open(newline="") as stream:
        rows = list(csv.reader(stream))
    assert rows[0][0] == "10/01/2021"
    by_day = {datetime.strptime(row[0], "%m/%d/%Y").date(): [D(row[1]), D(row[5])] for row in rows}
    assert len(by_day) == len(rows) and by_day[ENTER] == [D("9.50"), D(369828)]
    assert by_day[EXIT] == [D("8.29"), D(273901)]
    return {"original_record": bound, "receipt_manifest": prior.pin(manifest),
            "actual_archive_received_at": received["downloaded_at_utc"],
            "original_scope": received["timestamp_semantics"],
            "raw_open": {str(day): str(by_day[day][0]) for day in (ENTER, EXIT)}}


def listing_candidate(seat, source, sec):
    filing = sec["exact_sec_submissions"]["0001635088"]["filing_metadata"]
    cert = filing["0001354457-21-001105"]
    assert cert["form"] == "CERT" and cert["primaryDocument"] == "8A_Cert_ROIV.pdf"
    assert cert["acceptanceDateTime"] == "2021-10-01T12:53:24.000Z"
    assert prior.instant(cert["acceptanceDateTime"]) < prior.instant(seat["entry_at"])
    assert seat["frozen_label_status"] == "action_unresolved" and seat["entry_model_status"] == "MODELED_ENTRY_PASSES"
    assert (seat["membership_ticker"], seat["security_id"]) == ("ROIV", PERMANENT)
    actions, action_ref = prior.vendor_rows("actions", ["ticker", "date", "action", "contraticker", "value"], [
        [("ticker", "==", "ROIV"), ("date", ">=", str(ENTER)), ("date", "<=", str(EXIT))],
        [("ticker", "==", "ROIV"), ("date", ">", str(EXIT)), ("action", "==", "split")],
    ])
    found = {(r["date"], r["action"], r["contraticker"]) for r in actions}
    assert found == {(str(ENTER), action, ticker) for action, ticker in [
        ("sicchangeto", "N/A"), ("sicchangefrom", "N/A"), ("spacmerger", "N/A"),
        ("tickerchangefrom", "MAAC"), ("tickerchangeto", "ROIV")]}
    identity, id_ref = prior.vendor_rows("tickers", ["ticker", "permaticker", "exchange", "category", "cusips", "relatedtickers"],
                                         [("table", "==", "stocks"), ("ticker", "==", "ROIV")])
    only, = identity
    assert (only["permaticker"], only["exchange"]) == ("632367", "NASDAQ")
    assert set(only["cusips"].split()) == {"G76279101", "612657106"}
    assert "Common Stock" in only["category"] and "MAAC" in only["relatedtickers"].split()
    frozen = pool.group_table(source["raw_05_quotes"], [("permaticker", "==", 632367), ("date", "in", [ENTER, EXIT])],
                              ["ticker", "date", "open", "volume", "field_issue_mask", "zero_volume"])
    assert len(frozen) == 2 and all(pool.open_status(r) == "POSITIVE_FROZEN_DAILY_OPEN" for r in frozen)
    normalized, price_ref = prior.vendor_rows("stocks", ["ticker", "date", "open", "volume", "close", "closeunadj"],
                                               [("ticker", "==", "ROIV"), ("date", "in", [str(ENTER), str(EXIT)])])
    assert len(normalized) == 2 and all(q["close"] == q["closeunadj"] for q in normalized)
    kibot = raw_kibot_roiv()
    reference = {r["date"]: D(r["open"]) for r in normalized}
    assert reference == {str(r["date"]): D(str(r["open"])) for r in frozen}
    assert reference == {day: D(price) for day, price in kibot["raw_open"].items()}
    initial, final = D(seat["entry_open"]), D(seat["exit_open"])
    assert (initial, final) == (reference[str(ENTER)], reference[str(EXIT)])
    budget, quantity = D(seat["starting_slot_usd"]), D(seat["modeled_quantity"])
    assert quantity == pool.entry_size(initial, budget)
    buy, sell = pool.cents(quantity * initial), pool.cents(quantity * final)
    buy_fee, sell_fee = pool.cents(buy * pool.RATE), pool.cents(sell * pool.RATE)
    assert buy == D(seat["buy_notional"]) and buy_fee == D(seat["buy_fee"]) and buy_fee + sell_fee == 0
    assert budget - buy - buy_fee == D(seat["residual_cash_after_buy"])
    gross = (budget - buy + sell) / budget - 1
    return {"security_id": PERMANENT, "month": MONTH, "exposure_scope": "new_successor_position_at_original_open",
            "entry_at": seat["entry_at"], "exit_at": seat["exit_at"], "exact_slot_weight": seat["slot_weight_exact"],
            "fixed_slot_usd": str(budget), "modeled_quantity": str(quantity), "buy_usd": str(buy), "sell_usd": str(sell),
            "fees_usd": [str(buy_fee), str(sell_fee)], "gross_and_net_model_return_fraction": str(gross),
            "protected_vendor_sources": [id_ref, action_ref, price_ref], "supplier_primary_class": only,
            "action_rows": actions, "normalized_model_quotes": normalized, "independent_lab_market_evidence": kibot,
            "historic_project_receipt_at": None, "actual_open_auction": None}


def exact_pending():
    xml = {}
    for symbol, acc, scope in [("SEGG", "0001354457-21-001247", "units"),
                               ("XOG", "0001354457-21-001255", "Common Stock")]:
        path = FREE / f"raw/form25/{acc}.xml"
        document = ElementTree.parse(path)
        assert document.findtext("descriptionClassSecurity") == scope
        xml[symbol] = {"official_original": prior.pin(path), "sec_accession": acc, "class_in_document": scope}
    return {
        "202108 ROIV": "Predecessor MAAC is held before the action. Original exchange ratio and redemption treatment were not in the inspected local issuer evidence.",
        "202110 SEGG": xml["SEGG"] | {"remaining": "Form 25 only confirms units account. Original LTRY successor common listing and class-level opening evidence absent. SEGG-labeled backfill is not an independently named LTRY quote."},
        "202109 XOG": xml["XOG"] | {"remaining": "Nasdaq common removal document gives 11/1 date only. Same-session timing relative to XOG opening and the BCEI/CIVI entitlement is not established."},
    }


def run(out):
    assert prior.pin(TERMINAL)["sha256"] == TERMINAL_SHA
    previous = prior.read(TERMINAL)
    source = prior.read(pool.check_ref(previous["original_replay"]))
    seats = pool.load_json(source["full_pool_refusal_and_seats"])
    seat, = [r for r in seats[MONTH]["unresolved"] if r["security_id"] == PERMANENT]
    sec = sec_readback()
    case = listing_candidate(seat, source, sec)
    before = pool.load_json(previous["isolated_benchmark"])
    after = deepcopy(before)
    after.update(benchmark_id="window44-isolated-spinoffs-and-roiv-successor-open",
                 version="window44-roiv-successor-open-v1",
                 source=before["source"] + "; added independently verified ROIV successor-entry opening")
    period = after["periods"][1]
    assert period["member_gross_returns"][PERMANENT] is None
    period["member_gross_returns"][PERMANENT] = case["gross_and_net_model_return_fraction"]
    now = datetime.now(timezone.utc).isoformat()
    period["available_at"] = now
    assert all(new["eligibility"] == old["eligibility"] and new["cost_fraction"] == old["cost_fraction"] is None
               for old, new in zip(before["periods"], after["periods"], strict=True))
    matrix, = [r for r in pool.load_json(source["original_matrix"]) if r["order"] == 44]
    market = pool.load_json(matrix["market_input"])["benchmark_04_input"]
    reports = {}
    for name, archived in matrix["strategies"].items():
        files = archived["files"]
        ledger = pool.load_json(files["04_input.json"])
        original = pool.load_json(files["04_report.json"])
        assert prior.build_report(ledger, market) == original
        replacement = prior.build_report(ledger, market | {prior.BENCH: after})
        assert replacement["valuations"] == original["valuations"]
        assert replacement["benchmarks"]["market"] == original["benchmarks"]["market"]
        assert replacement["benchmarks"][prior.BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        checks = {}
        for index, month in enumerate(prior.SCOPE):
            points = original["valuations"][index:index + 2]
            a, b = [prior.benchmark_result(prior.BENCH, packet | {"periods": [packet["periods"][index]]},
                                           ledger, points) for packet in (before, after)]
            assert a["reason"] == b["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
            missing_a, missing_b = set(a["missing_members"]), set(b["missing_members"])
            assert missing_a - missing_b == ({PERMANENT} if month == MONTH else set()) and not (missing_b - missing_a)
            checks[month] = {"before": len(missing_a), "after": len(missing_b), "native_after": b}
        reports[name] = {"original_report": files["04_report.json"], "periods": checks,
                         "new_native_output": prior.save(out / f"{name}_04_READBACK.json", replacement)}
    return {"status": "ONE_REAL_SUCCESSOR_OPEN_LEG_REPLAYED_BY_ORIGINAL_04", "available_at": now,
            "increment": case, "prior_isolated_receipt": prior.pin(TERMINAL), "original_market_rules": source["license"],
            "sec_readback": sec, "pending_other_cases": exact_pending(), "native_reports": reports,
            "isolated_strict_package": prior.save(out / "ISOLATED_BENCHMARK.json", after),
            "official_missing": source["unknown_pool_slots"], "official_added": 0, "strict_full_equity_return": None}


if __name__ == "__main__":
    label, = sys.argv[1:]
    out = HERE / label
    assert out.parent == HERE and out.name.startswith("run-")
    out.mkdir()
    print(json.dumps(prior.save(out / "RESULT.json", run(out)), ensure_ascii=False))
