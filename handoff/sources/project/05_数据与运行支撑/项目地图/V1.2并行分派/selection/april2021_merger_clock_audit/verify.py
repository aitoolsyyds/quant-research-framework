"""Bind March/April merger filing clocks to the original same-pool replay."""

import argparse
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from urllib.request import Request, urlopen


HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
PRIOR = SELECTION / "next_same_pool_evidence_candidate"
SPEC = spec_from_file_location("original_same_pool_readback", PRIOR / "audit.py")
original = module_from_spec(SPEC)
SPEC.loader.exec_module(original)

SEC = "https://data.sec.gov/submissions/CIK{}.json"
FILES = {"SYNC": ("0001408278", {"0001354457-21-000438", "0001193125-21-101440", "0001193125-21-103408"}),
         "HMSY": ("0001196501", {"0001354457-21-000440", "0001104659-21-045610"})}
END = "2021-04-01T13:30:00+00:00"
SID = "SHARADAR:193887"
HMS = "SHARADAR:195491"
ANNOUNCEMENTS = {
    "sync_exchange_filing": "https://www.sec.gov/Archives/edgar/data/1354457/000135445721000438/0001354457-21-000438-index-headers.html",
    "sync_tender_terms": "https://www.sec.gov/Archives/edgar/data/1408278/000119312521101440/d106085dsc14d9a.htm",
    "sync_exchange_confirmation": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2021-45",
    "hmsy_exchange_filing": "https://www.sec.gov/Archives/edgar/data/1196501/000135445721000440/0001354457-21-000440-index.html",
    "hmsy_issuer_completion": "https://www.sec.gov/Archives/edgar/data/1196501/000110465921045610/tm2111544d1_8k.htm",
}


def save(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    assert original.load(path) == value


def sec_capture():
    filings = {}
    for ticker, (cik, wanted) in FILES.items():
        url = SEC.format(cik)
        request = Request(url, headers={"User-Agent": "Public filings research historical audit (automated low volume)"})
        with urlopen(request, timeout=10) as response:
            payload = json.load(response)
        assert int(payload["cik"]) == int(cik)
        data = payload["filings"]["recent"]
        rows = {accession: {column: data[column][index] for column in (
            "acceptanceDateTime", "filingDate", "form", "primaryDocument")}
            for index, accession in enumerate(data["accessionNumber"]) if accession in wanted}
        assert set(rows) == wanted
        filings[ticker] = {"source": url, "filings": rows}
    return {"captured_at": datetime.now(timezone.utc).isoformat(), "public_filings": filings,
            "announcement_refs": ANNOUNCEMENTS, "historical_project_received_at": None,
            "approved_historical_equivalent": None, "formal_cash_posting_at": None}


def clock_readback(data):
    receipts = data["public_filings"]
    for ticker, (cik, expected) in FILES.items():
        assert receipts[ticker]["source"] == SEC.format(cik) and set(receipts[ticker]["filings"]) == expected
    assert data["announcement_refs"] == ANNOUNCEMENTS
    end = datetime.fromisoformat(END)
    timing = {}
    for ticker, note, closed in (("SYNC", "0001354457-21-000438", "0001193125-21-103408"),
                                 ("HMSY", "0001354457-21-000440", "0001104659-21-045610")):
        rows = receipts[ticker]["filings"]
        assert rows[note]["form"] == "25-NSE" and rows[closed]["form"] == "8-K"
        notice = datetime.fromisoformat(rows[note]["acceptanceDateTime"])
        filing = datetime.fromisoformat(rows[closed]["acceptanceDateTime"])
        assert filing > end and notice < filing
        timing[ticker] = {"exchange_edgar_clock": notice.isoformat(), "completion_8k_edgar_clock": filing.isoformat(),
                          "exchange_filing_seconds_to_cutoff": int((end-notice).total_seconds())}
    tender = receipts["SYNC"]["filings"]["0001193125-21-101440"]
    assert tender["form"] == "SC 14D9/A" and datetime.fromisoformat(tender["acceptanceDateTime"]) < end
    assert timing["SYNC"]["exchange_filing_seconds_to_cutoff"] == 1351
    assert timing["HMSY"]["exchange_filing_seconds_to_cutoff"] == -20666
    return timing


def replay(data):
    pins = {name: original.ref(SELECTION / path, sha) for name, (path, sha) in original.PINS.items()}
    old = PRIOR / "ISOLATED_04_PACKETS.json"
    pins["previous_scenarios"] = original.ref(old)
    old_packets = original.load(old)
    gaps = original.rows(Path(pins["gaps"]["path"]))
    gap_sets = [{row["security_id"] for row in gaps if row["score_month"] == m} for m in original.MONTHS]
    assert list(map(len, gap_sets)) == [18, 28, 22] and {SID, HMS} <= gap_sets[-1]
    seat, = [row for row in original.rows(Path(pins["seats"]["path"]))
             if row["score_month"] == "202102" and row["security_id"] == SID]
    assert seat["membership_ticker"] == "SYNC" and seat["entry_proof"] == "POSITIVE_FROZEN_DAILY_OPEN"
    assert seat["exit_proof"] == "NO_FROZEN_EXACT_OPEN_ROW" and seat["exit_at"] == END
    before = old_packets["wave40_holder_sensitivity"]
    candidate = deepcopy(before)
    candidate.update(benchmark_id="SYNC-public-merger-clock-sensitivity",
                     source="Retrospective public filing clock and modeled cash entitlement; no account intake or cash receipt",
                     version="SYNC-25NSE-pre-open-cash-entitlement-only")
    last = candidate["periods"][-1]
    members = len(last["eligibility"]["members"])
    assert last["end_at"] == END and last["member_gross_returns"][SID] is last["member_gross_returns"][HMS] is None
    model = original.model

    def mark(denominator):
        with localcontext() as context:
            context.prec = 48
            opening = Decimal(seat["entry_open"])
            qty = model.entry_size(opening, Decimal(1000) / denominator)
            buy = model.cents(qty * opening)
            receivable = model.cents(qty * Decimal("2.20"))
            return {"members": denominator, "modeled_shares": str(qty), "entry_notional": str(buy),
                    "modeled_receivable": str(receivable), "gross_return_decimal": str((receivable-buy)*denominator/1000)}

    frozen, private = mark(int(seat["parent_denominator"])), mark(members)
    assert Decimal(frozen["modeled_shares"]) == Decimal(seat["modeled_quantity"])
    assert frozen["entry_notional"] == seat["buy_notional"]
    last["member_gross_returns"][SID] = private["gross_return_decimal"]
    last["available_at"] = data["captured_at"]
    assert all(candidate["periods"][i] == before["periods"][i] for i in (0, 1))
    assert last["eligibility"] == before["periods"][-1]["eligibility"]
    basis = original.load(Path(pins["basis"]["path"]))
    market = original.load(Path(pins["market"]["path"]))["benchmark_04_input"]
    reports = original.run_native(basis, market, {"original_nulls": old_packets["original_nulls"],
                                  "baseline_isolated": before, "sync_cash_entitlement_sensitivity": candidate}, gap_sets)
    for view in reports.values():
        for name, counts in (("original_nulls", [18, 28, 22]), ("baseline_isolated", [4, 4, 4]),
                             ("sync_cash_entitlement_sensitivity", [4, 4, 3])):
            scenario = view["scenarios"][name]
            assert [row["unresolved_count_in_input"] for row in scenario["monthly"]] == counts
        assert HMS in view["scenarios"]["sync_cash_entitlement_sensitivity"]["monthly"][-1]["native_result"]["missing_members"]
    return {"status": "SYNC_PRE_OPEN_PUBLIC_EVIDENCE_FORMAL_MEMBER_UNCHANGED", "score_month": "202102",
            "valuation_cutoff": END, "filing_clocks": clock_readback(data), "source_refs": pins,
            "cash_entitlement_sensitivity": {"frozen_denominator": frozen, "isolated_denominator": private},
            "formal_unknown": 68, "formal_added": 0, "actual_account_cash_receipt": None,
            "historical_member_eligibility_changed": False}, reports


if __name__ == "__main__":
    assert __debug__, "UNOPTIMIZED_PYTHON_REQUIRED"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("capture", "verify"))
    mode = parser.parse_args().mode
    paths = [HERE / file for file in ("PUBLIC_CLOCKS.json", "RESULT.json", "ORIGINAL_04_READBACK.json")]
    if mode == "capture":
        assert not any(path.exists() for path in paths)
        published = sec_capture()
    else:
        published = original.load(paths[0])
    result, readback = replay(published)
    for path, value in zip(paths, (published, result, readback), strict=True):
        if mode == "capture":
            save(path, value)
        else:
            assert original.load(path) == value
    print(result["status"], result["filing_clocks"], result["cash_entitlement_sensitivity"])
