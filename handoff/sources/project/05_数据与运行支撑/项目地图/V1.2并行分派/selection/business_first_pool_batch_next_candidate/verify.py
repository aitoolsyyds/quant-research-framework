"""Read four fixed merger cash components through the original Window 44 04 reports."""
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal as D
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from xml.etree import ElementTree
from zipfile import ZipFile
import json
import sys

HERE = Path(__file__).resolve().parent
PREDECESSOR = HERE.parent / "business_first_pool_additional_legs_candidate"
spec = spec_from_file_location("_window44_successor_predecessor", PREDECESSOR / "verify.py")
handoff = module_from_spec(spec)
spec.loader.exec_module(handoff)
prior, pool = handoff.prior, handoff.pool
BASE = PREDECESSOR / "run-001/RESULT.json"
BASE_SHA = "33d057565a428ceddd68842652c52ae7217efe243399caa1bd01589afeae381b"
ACTIONS = handoff.VENDOR.parent / "Sharadar研究适用性审查_2026-12-01/rights_support_v1/actions_native_inputs_units_v2.parquet"
# Matched on ordinary-share cash evidence and unambiguous terminal dates before reading returns.
CASES = (
    ("202108", 116464, "TBIO1", "0001693415", "0001193125-21-272462", "0001354457-21-001039", "2021-09-14", "2021-09-14", {"S", "J"}),
    ("202109", 196383, "STMP", "0001082923", "0001140361-21-033695", "0001354457-21-001120", "2021-10-04", "2021-10-05", {"D"}),
    ("202110", 124330, "KDMN", "0001557142", "0001140361-21-037256", "0001354457-21-001309", "2021-11-09", "2021-11-09", {"D"}),
    ("202110", 193608, "ECHO2", "0001426945", "0001104659-21-142821", "0001354457-21-001370", "2021-11-22", "2021-11-23", {"D"}),
)
MODEL_EXCLUDED = {
    "CSOD": "Three matching Form4 lines resolve to one reported owner; other ordinary-share dispositions show no price. Hold for separate complete terms.",
    "QADB": "Two ordinary classes. The local Form4 extract is labeled Com without identifying A/B; no exact cross-class use.",
    "FLXN1": "Matching ordinary-share cash disposals establish the fixed leg only. Full additional-rights terms are unavailable here.",
    "ADMS": "Non-derivative terminal dispositions lack a price in the local extract; possible extra rights remain open.",
    "XLRN": "Common share tender-disposition rows lack the per-share price in the local extract.",
    "RAVN": "Common share zero-balance rows lack the per-share price in the local extract.",
    "IEC": "Common share tender-disposition rows lack the per-share price in the local extract.",
}


def regulatory(wrapper, cik, filed_8k, form25, event_day):
    member = f"CIK{cik}.json"
    raw = wrapper.read(member)
    root = json.loads(raw)
    assert root["cik"] == cik or int(root["cik"]) == int(cik)
    latest = root["filings"]["recent"]
    accepted = {acc: {key: latest[key][index] for key in (
        "form", "items", "reportDate", "filingDate", "acceptanceDateTime", "primaryDocument")}
        for index, acc in enumerate(latest["accessionNumber"]) if acc in {filed_8k, form25}}
    assert set(accepted) == {filed_8k, form25}
    assert accepted[filed_8k]["form"] == "8-K" and "2.01" in accepted[filed_8k]["items"].split(",")
    assert accepted[filed_8k]["reportDate"] == event_day
    assert accepted[form25]["form"] == "25-NSE" and accepted[form25]["filingDate"] == event_day
    xml = handoff.FREE / f"raw/form25/{form25}.xml"
    document = ElementTree.parse(xml)
    assert document.findtext("descriptionClassSecurity").strip().lower() == "common stock"
    assert document.findtext("issuer/cik") == cik and document.findtext("exchange/cik") == "0001354457"
    assert document.findtext("signatureData/signatureDate") == event_day
    return {"issuer_cik": cik, "issuer_name": root["name"], "source_member": member,
            "source_member_crc32": f"{wrapper.getinfo(member).CRC:08x}", "source_member_sha256": sha256(raw).hexdigest(),
            "completion_8k_submission": accepted[filed_8k] | {"accession": filed_8k},
            "exchange_common_stock_form25": accepted[form25] | {"accession": form25, "source": prior.pin(xml)}}


def cash_case(case, seat, quote_ref, wrapper):
    month, number, ticker, cik, filed_8k, form25, vendor_day, event_day, allowed_codes = case
    start, end = (date.fromisoformat(seat[key][:10]) for key in ("entry_at", "exit_at"))
    assert start < date.fromisoformat(vendor_day) <= date.fromisoformat(event_day) < end
    assert (seat["security_id"], seat["membership_ticker"], seat["category_snapshot"], seat["exchange_at_decision"]) == (
        f"SHARADAR:{number}", ticker, "Domestic Common Stock", "NASDAQ")
    assert seat["entry_model_status"] == "MODELED_ENTRY_PASSES" and seat["frozen_label_status"] == "action_unresolved"
    assert seat["exit_proof"] == "NO_FROZEN_EXACT_OPEN_ROW"

    source = regulatory(wrapper, cik, filed_8k, form25, event_day)
    metadata, identity_ref = prior.vendor_rows("tickers", ["ticker", "permaticker", "category", "cusips", "secfilings", "currency"],
                                               [("table", "==", "stocks"), ("ticker", "==", ticker)])
    identity, = metadata
    assert (identity["permaticker"], identity["category"], identity["currency"]) == (str(number), "Domestic Common Stock", "USD")
    assert identity["secfilings"].endswith("CIK=" + cik)

    actions = pool.pq.read_table(ACTIONS, columns=["date", "action", "value", "ticker", "contraticker",
                                                                 "official_unittype", "source_unit_mode", "known_additional_rights_exception"],
                                 filters=[("permaticker", "==", number), ("date", ">=", str(start))],
                                 use_threads=False, pre_buffer=False).to_pylist()
    assert not any(row["action"] in {"split", "adrratiosplit", "splitdividend", "stockdividend"} for row in actions)
    active = [row for row in actions if row["date"] <= str(end)]
    assert not any(row["known_additional_rights_exception"] for row in active)
    ancillary = {"acquisitionby", "delisted", "tickerchangefrom", "tickerchangeto", "relation"}
    cash, = [row for row in active if row["action"] not in ancillary]
    assert (cash["action"], cash["ticker"], cash["date"], cash["official_unittype"], cash["source_unit_mode"]) == (
        "acquisitioncash", ticker, vendor_day, "USD/share", "USD_PER_EVENT_NOMINAL_TARGET_SHARE")
    assert sum(row["action"] == "delisted" for row in active) == 1
    amount = D(cash["value"])
    assert amount > 0

    cols = ["ticker", "date", "formtype", "transactiondate", "securityadcode", "transactioncode", "transactionshares",
            "sharesownedfollowingtransaction", "transactionpricepershare", "securitytitle", "ownername"]
    filings, disposition_ref = prior.vendor_rows("insiders", cols, [
        ("ticker", "==", ticker), ("transactiondate", "==", event_day),
        ("securityadcode", "==", "ND"), ("securitytitle", "==", "Com"), ("sharesownedfollowingtransaction", "==", "0"),
    ])
    realized = [r for r in filings if r["transactioncode"] in allowed_codes and r["transactionpricepershare"] and
                D(r["transactionpricepershare"]) == amount and D(r["transactionshares"]) < 0 and r["formtype"] == "4"]
    owners = {r["ownername"] for r in realized}
    assert len(owners) >= 2 and all(prior.instant(r["date"] + "T23:59:59Z") < prior.instant(seat["exit_at"]) for r in realized), (ticker, len(owners), len(realized))

    native, = pool.group_table(quote_ref, [("permaticker", "==", number), ("date", "==", start)],
                               ["ticker", "date", "open", "volume", "zero_volume", "field_issue_mask"])
    market, = prior.vendor_rows("stocks", ["ticker", "date", "open", "volume", "close", "closeunadj"],
                                [("ticker", "==", ticker), ("date", "==", start.isoformat())])[0]
    entry = D(seat["entry_open"])
    assert pool.open_status(native) == "POSITIVE_FROZEN_DAILY_OPEN" and native["ticker"] == ticker
    assert D(str(native["open"])) == entry == D(market["open"]) and D(str(native["volume"])) == D(market["volume"]) > 0
    assert market["close"] == market["closeunadj"]
    assert not pool.group_table(quote_ref, [("permaticker", "==", number), ("date", "==", end)], ["ticker"])
    budget, shares = D(seat["starting_slot_usd"]), D(seat["modeled_quantity"])
    assert shares == pool.entry_size(entry, budget)
    notional, entitlement = pool.cents(shares * entry), pool.cents(shares * amount)
    fees = pool.cents(notional * pool.RATE)
    assert notional == D(seat["buy_notional"]) and fees == D(seat["buy_fee"]) == 0
    assert budget - notional - fees == D(seat["residual_cash_after_buy"])
    gross = (budget - notional + entitlement) / budget - 1
    return {"score_month": month, "security_id": seat["security_id"], "archive_symbol": ticker,
            "entry_at": seat["entry_at"], "exit_at": seat["exit_at"], "economic_right_day": event_day,
            "entry_price": str(entry), "nominal_USD_per_common_share": str(amount),
            "slot_start_usd": str(budget), "shares": str(shares), "buy_usd": str(notional),
            "modeled_fixed_cash_receivable_usd": str(entitlement), "entry_fee_usd": str(fees),
            "gross_and_net_model_return_fraction": str(gross),
            "right_is_retrospective_and_not_cash_in_account": True, "original_custody_cash_receipt_at": None,
            "matching_raw_common_dispositions": {
                "independent_reported_owner_count": len(owners), "matching_rows": len(realized),
                "form4_transaction_codes": dict(Counter(r["transactioncode"] for r in realized)),
                "actual_custody_owners_read_as_evidence_only": True,
            }, "common_share_identifiers": identity,
            "bound_actions": active, "vendor_source_refs": [identity_ref, disposition_ref],
            "regulatory_sources": source}



def excluded_readback():
    events = {
        "CSOD": ("2021-10-15", "57.5"), "QADB": ("2021-11-05", "87.5"),
        "FLXN1": ("2021-11-19", "8.5"), "ADMS": ("2021-11-24", "8.1"),
        "XLRN": ("2021-11-19", "180"), "RAVN": ("2021-11-30", "58"),
        "IEC": ("2021-10-05", "15.35"),
    }
    records, reference = prior.vendor_rows("insiders", ["ticker", "transactiondate", "securitytitle", "transactioncode",
                                                         "transactionpricepershare", "ownername", "transactionshares"],
        [("ticker", "in", list(events)), ("transactiondate", "in", sorted({d for d, _ in events.values()})),
         ("securityadcode", "==", "ND"), ("securitytitle", "==", "Com"), ("sharesownedfollowingtransaction", "==", "0")])
    output = {}
    for symbol, (day, amount) in events.items():
        rows = [row for row in records if (row["ticker"], row["transactiondate"]) == (symbol, day)]
        matches = [r for r in rows if r["transactionpricepershare"] and D(r["transactionpricepershare"]) == D(amount)]
        output[symbol] = {"ordinary_title": "Com", "event_day": day, "supplier_cash": amount,
                          "matching_price_rows": len(matches), "matching_distinct_owners": len({r["ownername"] for r in matches}),
                          "unpriced_rows": sum(not r["transactionpricepershare"] for r in rows),
                          "remaining": MODEL_EXCLUDED[symbol]}
    assert output["CSOD"]["matching_price_rows"] == 3 and output["CSOD"]["matching_distinct_owners"] == 1
    assert output["QADB"]["matching_distinct_owners"] == 1
    assert output["FLXN1"]["matching_price_rows"] > 0
    assert all(output[symbol]["unpriced_rows"] > 0 for symbol in ("ADMS", "XLRN", "RAVN", "IEC"))
    return {"native_vendor_source": reference, "securities": output}


def replay(out):
    assert prior.pin(BASE)["sha256"] == BASE_SHA
    old_result = prior.read(BASE)
    old = pool.load_json(old_result["isolated_strict_package"])
    original_anchor = pool.load_json(old_result["prior_isolated_receipt"])
    source = pool.load_json(original_anchor["original_replay"])
    seats = pool.load_json(source["full_pool_refusal_and_seats"])
    before = {m: {r["security_id"]: r for r in p["unresolved"]} for m, p in seats.items()}
    with ZipFile(handoff.SEC) as wrapper:
        overlay = [cash_case(k, before[k[0]][f"SHARADAR:{k[1]}"], source["raw_05_quotes"], wrapper) for k in CASES]
    now = datetime.now(timezone.utc).isoformat()
    updated = deepcopy(old)
    updated.update(benchmark_id="window44-isolated-fixed-cash-ordinary-share-components",
                   version="window44-fixed-cash-readback-v1",
                   source=old["source"] + "; SEC-linked fixed cash for four ordinary-share exits")
    for month, old_period, updated_period in zip(prior.SCOPE, old["periods"], updated["periods"], strict=True):
        assert old_period["eligibility"] == updated_period["eligibility"]
        assert old_period["cost_fraction"] == updated_period["cost_fraction"] is None
        for row in [row for row in overlay if row["score_month"] == month]:
            assert old_period["member_gross_returns"][row["security_id"]] is None
            updated_period["member_gross_returns"][row["security_id"]] = row["gross_and_net_model_return_fraction"]
            updated_period["available_at"] = now
    target, = [r for r in pool.load_json(source["original_matrix"]) if r["order"] == 44]
    market = pool.load_json(target["market_input"])["benchmark_04_input"]
    reports = {}
    for factor, strategy in target["strategies"].items():
        inputs = strategy["files"]
        ledger, report = [pool.load_json(inputs[name]) for name in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == report
        candidate = prior.build_report(ledger, market | {prior.BENCH: updated})
        assert candidate["valuations"] == report["valuations"] and candidate["benchmarks"]["market"] == report["benchmarks"]["market"]
        assert candidate["benchmarks"][prior.BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        periods = {}
        for index, month in enumerate(prior.SCOPE):
            values = report["valuations"][index:index + 2]
            a, b = [prior.benchmark_result(prior.BENCH, item | {"periods": [item["periods"][index]]}, ledger, values)
                    for item in (old, updated)]
            expected = {r["security_id"] for r in overlay if r["score_month"] == month}
            assert a["reason"] == b["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
            assert set(b["missing_members"]) == set(a["missing_members"]) - expected
            periods[month] = {"before": len(a["missing_members"]), "after": len(b["missing_members"]),
                              "removed": sorted(expected), "native_verdict": b}
        reports[factor] = {"periods": periods, "official_04": inputs["04_report.json"],
                           "isolated_04": prior.save(out / f"{factor}_04_READBACK.json", candidate)}
    return {"status": "FOUR_FIXED_CASH_RIGHTS_ORIGINAL_04_ISOLATED_READBACK",
            "mask": "retrospective_economic_receivables_only", "first_overlay_available_at": now,
            "predecessor": prior.pin(BASE), "original_research": old_result["prior_isolated_receipt"],
            "native_action_units": prior.pin(ACTIONS), "licence": source["license"],
            "archival_receipts": {name: {"ref": prior.pin(handoff.VENDOR / f"evidence/{name}.json"),
                                       "actual_received_at": prior.read(handoff.VENDOR / f"evidence/{name}.json")["completed_at"]}
                                  for name in ("actions", "stocks", "insiders", "tickers")},
            "sec_archive_receipt": prior.pin(handoff.SEC.with_suffix(".zip.meta.json")),
            "applied": overlay, "excluded_close_cases": excluded_readback(), "native_04": reports,
            "private_benchmark": prior.save(out / "ISOLATED_BENCHMARK.json", updated),
            "formal_missing": source["unknown_pool_slots"], "formal_rows_added": 0, "strict_same_pool_return": None}


if __name__ == "__main__":
    label, = sys.argv[1:]
    out = HERE / label
    assert out.parent == HERE and out.name.startswith("run-")
    out.mkdir()
    print(json.dumps(prior.save(out / "RESULT.json", replay(out)), ensure_ascii=False))
