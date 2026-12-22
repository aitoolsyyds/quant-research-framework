"""Read the IEC, RAVN and NextNav prerequisites against the accepted 181-seat overlay."""
import csv
from datetime import date, datetime, timezone
from decimal import Decimal
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from xml.etree import ElementTree
from zipfile import ZipFile


HERE = Path(__file__).resolve().parent
PREDECESSOR = HERE.parent / "formal_gap_batch_triage/run-cash-moderator-001/RESULT.json"
PREDECESSOR_SHA = "5f7d58e32d7da58ceca9f31a0e528bb1dc4af2d97aea143f5d04d6b1c517d072"
spec = spec_from_file_location("_iec_ravn_nextnav_native", HERE.parent / "verify.py")
original = module_from_spec(spec)
spec.loader.exec_module(original)
prior, pool = original.prior, original.pool
FREE = original.previous.handoff.FREE
SCOPE = (
    ("202109", "IEC", 199636, "0000049728", "0001193125-21-292151", "0001354457-21-001121"),
    ("202110", "RAVN", 199397, "0000082166", "0000950103-21-018769", "0001354457-21-001381"),
    ("202109", "NN", 632412, "0001865631", "0001213900-21-055141", "0001354457-21-001243"),
)


def original_form25(archive, cik, accession, manifest):
    filing = original.archive_filing(archive, cik, accession)
    assert filing["form"] == "25-NSE"
    item, = [r for r in manifest if r["accession"] == accession and r["status"] == "downloaded"]
    xml = FREE / f"raw/form25/{accession}.xml"
    binding = prior.pin(xml)
    assert all(binding[k] == item[k] for k in ("path", "sha256", "bytes"))
    document = ElementTree.parse(xml)
    assert document.findtext("issuer/cik") == cik and document.findtext("exchange/cik") == "0001354457"
    assert item["license_status"] == "SEC_public_information_with_attribution"
    assert item["acceptance_at_utc"] == filing["acceptanceDateTime"]
    assert document.findtext("descriptionClassSecurity") == "Common Stock"
    return filing | {"original_xml": binding, "security_class": "Common Stock", "receipt_at_utc": item["downloaded_at_utc"],
                     "license": item["license_status"]}


def kibot_diagnostic(seat):
    source = FREE / "price_manifest.jsonl"
    symbols = (("TMTS", "entry_at", "entry_open"), ("NN", "exit_at", "exit_open"))
    with source.open() as stream:
        receipts = [json.loads(line) for line in stream if ('"symbol": "TMTS"' in line or '"symbol": "NN"' in line)
                    and '"adjustment_mode": "raw"' in line]
    result = {}
    for symbol, endpoint, open_key in symbols:
        item, = [r for r in receipts if r["symbol"] == symbol and r["status"] == "downloaded"]
        artifact = FREE / f"raw/kibot/raw/{symbol}.csv"
        pinned = prior.pin(artifact)
        assert all(pinned[k] == item[k] for k in ("path", "sha256", "bytes"))
        assert item["license_status"] == "vendor_license_internal_use_archive_no_redistribution"
        day = date.fromisoformat(seat[endpoint][:10]).strftime("%m/%d/%Y")
        with artifact.open() as stream:
            quote, = [r for r in csv.reader(stream) if r[0] == day]
        assert Decimal(quote[1]) == Decimal(seat[open_key]) and Decimal(quote[5]) > 0
        result[symbol] = {"artifact": pinned, "date": day, "open": quote[1], "volume": quote[5],
                          "research_status": item["research_status"], "downloaded_at_utc": item["downloaded_at_utc"]}
    return {"use": "priced diagnostics only; archived files pending issuer identity and use clearance", "quote_receipts": result,
            "price_manifest": prior.pin(source)}


def run(out):
    base_ref = prior.pin(PREDECESSOR)
    assert base_ref["sha256"] == PREDECESSOR_SHA
    base = prior.read(PREDECESSOR)
    triage = pool.load_json(base["triage_184_baseline"])
    original_ref = triage["sources"]["original_window"]
    frozen = pool.load_json(original_ref)
    seats = pool.load_json(frozen["full_pool_refusal_and_seats"])
    formal = pool.load_json(frozen["exact_same_pool_benchmark_input"])
    overlay = pool.load_json(base["isolated_benchmark"])
    source_receipt = pool.load_json(triage["sources"]["local_sec_receipt"])
    sec = original.previous.handoff.SEC
    assert source_receipt["bytes"] == sec.stat().st_size and source_receipt["status"] == "downloaded"
    form_manifest = FREE / "form25_manifest.jsonl"
    ids25 = {scope[-1] for scope in SCOPE if scope[1] != "NN"}
    with form_manifest.open() as stream:
        receipts25 = [json.loads(line) for line in stream if any(accession in line for accession in ids25)]

    target_seats = [next(s for s in seats[month]["unresolved"] if s["security_id"] == f"SHARADAR:{perm}")
                    for month, _, perm, *_ in SCOPE]
    dates = [[date.fromisoformat(s[k][:10]) for k in ("entry_at", "exit_at")] for s in target_seats]
    df = pool.group_table(frozen["raw_05_quotes"], [[("permaticker", "==", spec[2]), ("date", "in", days)]
                                                    for spec, days in zip(SCOPE, dates, strict=True)],
                          ["permaticker", "ticker", "date", "open", "volume", "field_issue_mask", "zero_volume"])
    targets = []
    with ZipFile(sec) as archive:
        for (month, ticker, perm, cik, accession, last_form), seat, days in zip(SCOPE, target_seats, dates, strict=True):
            assert seat["membership_ticker"] == ticker and seat["entry_model_status"] == "MODELED_ENTRY_PASSES"
            phase = prior.SCOPE.index(month)
            id_ = seat["security_id"]
            assert formal["periods"][phase]["member_gross_returns"][id_] is None
            assert overlay["periods"][phase]["member_gross_returns"][id_] is None
            quotes = {str(r["date"]): r for r in df if r["permaticker"] == perm}
            start, end = [d.isoformat() for d in days]
            assert set(quotes) == ({start, end} if ticker == "NN" else {start})
            for endpoint, quote in ((day, quotes[day]) for day in (start, end) if day in quotes):
                field = "entry" if endpoint == start else "exit"
                assert pool.open_status(quote) == "POSITIVE_FROZEN_DAILY_OPEN" and quote["ticker"] == ticker
                assert Decimal(str(quote["open"])) == Decimal(seat[f"{field}_open"])
                assert Decimal(str(quote["volume"])) == Decimal(seat[f"{field}_daily_volume"])
                quote["date"] = endpoint
            ids, identity_ref = prior.vendor_rows("tickers", ["ticker", "permaticker", "cusips", "secfilings", "currency", "exchange", "relatedtickers"],
                [("table", "==", "stocks"), ("ticker", "in", [ticker, "TMTS"] if ticker == "NN" else [ticker])])
            identity, = [r for r in ids if r["ticker"] == ticker]
            assert (identity["permaticker"], identity["currency"], identity["exchange"]) == (str(perm), "USD", "NASDAQ")
            assert identity["secfilings"].endswith("CIK=" + cik)
            action = pool.pq.read_table(original.previous.ACTIONS, filters=[("permaticker", "==", perm), ("date", ">=", start), ("date", "<=", end)],
                                        use_threads=False, pre_buffer=False).to_pylist()
            filing = original.archive_filing(archive, cik, accession)
            assert "2.01" in filing["items"].split(",") and filing["form"] == "8-K"
            assert prior.instant(seat["entry_at"]) < prior.instant(filing["acceptanceDateTime"]) < prior.instant(seat["exit_at"])
            base_case = {"ticker": ticker, "month": month, "security_id": id_, "frozen_seat": seat, "frozen_quotes": quotes,
                         "source_issuer_8k_metadata": filing, "identity": identity, "vendor_identity_source": identity_ref,
                         "native_vendor_actions": action, "model_retrospective_return": None}
            if ticker == "NN":
                cert = original.archive_filing(archive, cik, last_form)
                assert cert["form"] == "CERT" and cert["primaryDocument"] == "8A_Cert_NN.pdf"
                wrong_ticker, = [r for r in ids if r["ticker"] == "TMTS"]
                assert wrong_ticker["permaticker"] == "646610" and wrong_ticker["cusips"] == "G8303R100"
                assert set(identity["cusips"].split()) == {"65345N106", "84677L109"}
                base_case.update(cert_metadata=cert, unrelated_reused_ticker_identity=wrong_ticker,
                                 raw_open_diagnostic=kibot_diagnostic(seat),
                                 minimum_source="Original 8-K Item 2.01, merger terms and Nasdaq successor mapping of legacy TMTS Class A CUSIP 84677L109 to NN CUSIP 65345N106, common stock conversion ratio, redemption status and any other consideration legs.")
            else:
                cash, = [r for r in action if r["action"] == "acquisitioncash"]
                assert cash["source_unit_mode"] == "USD_PER_EVENT_NOMINAL_TARGET_SHARE"
                base_case.update(form25=original_form25(archive, cik, last_form, receipts25),
                                 minimum_source="Original issuer 8-K and transaction terms for eligible outstanding common shares: cash per share, any exclusions, effective holding window and tender/merger timing if relevant.")
            targets.append(base_case)

    matrix, = [r for r in pool.load_json(frozen["original_matrix"]) if r["order"] == 44]
    market = pool.load_json(matrix["market_input"])["benchmark_04_input"]
    checks = {}
    for factor, strategy in matrix["strategies"].items():
        refs = strategy["files"]
        ledger, posted = [pool.load_json(refs[key]) for key in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == posted
        report = prior.build_report(ledger, market | {prior.BENCH: overlay})
        assert report == pool.load_json(base["original_04"][factor]["isolated_04_report"])
        counts = {}
        for i, month in enumerate(prior.SCOPE):
            keys = {t["security_id"] for t in targets if t["month"] == month}
            a, b = [prior.benchmark_result(prior.BENCH, p | {"periods": [p["periods"][i]]}, ledger, posted["valuations"][i:i + 2])
                    for p in (formal, overlay)]
            assert a["reason"] == b["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
            assert keys <= set(a["missing_members"]) & set(b["missing_members"])
            counts[month] = {"formal": len(a["missing_members"]), "isolated": len(b["missing_members"]), "explicitly_withheld": sorted(keys)}
        assert sum(r["formal"] for r in counts.values()) == 195 and sum(r["isolated"] for r in counts.values()) == 181
        checks[factor] = {"periods": counts, "original_04_readback": prior.save(out / f"{factor}_04_READBACK.json", report)}
    return {"status": "THREE_LOCAL_ENTRY_QUALIFIED_SLOTS_WAITING_FOR_PRIMARY_TERMS", "window": 44,
            "observed_at_utc": datetime.now(timezone.utc).isoformat(), "predecessor_181": base_ref, "original_window": original_ref,
            "native_action_units": prior.pin(original.previous.ACTIONS), "kept_isolated_benchmark": base["isolated_benchmark"],
            "candidate_slots": targets, "formal_missing": 195, "isolated_missing": 181, "formal_rows_added": 0,
            "original_04": checks}


if __name__ == "__main__":
    label, = sys.argv[1:]
    output = HERE / label
    assert output.parent == HERE and label.startswith("run-")
    output.mkdir()
    print(json.dumps(prior.save(output / "RESULT.json", run(output)), ensure_ascii=False))
