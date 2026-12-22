"""Replay two documented nonredeeming ordinary-share continuations in native 04."""
from copy import deepcopy
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import sys
from zipfile import ZipFile
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup


HERE = Path(__file__).resolve().parent
spec = spec_from_file_location("_window44_private_source", HERE.parent / "verify.py")
existing = module_from_spec(spec)
spec.loader.exec_module(existing)
prior, pool = existing.prior, existing.pool
DAY_START, DAY_END = "2021-11-01", "2021-12-01"
MONTH = "202110"
NY = ZoneInfo("America/New_York")
RULE = {"tickerchangefrom", "tickerchangeto", "namechangefrom", "namechangeto",
        "sicchangefrom", "sicchangeto", "relation", "spacmerger"}
TERMS = {
    "AUR": {
        "id": 634419, "cik": "0001828108", "accession": "0001193125-21-319524",
        "member_sha": "9a594f325b8e9922d1e7034cd80f9c564952ba55a7b272f7c041622b248593e6",
        "legal_day": "2021-11-03", "first_successor_session": "2021-11-04",
        "old": ("RTPY", "G7484L106", "Class A Ordinary Shares"), "unit": "RTPYU",
        "new": ("AUR", "051774107", "Class A Common Stock"),
        "notice_id": "ECA2021-243", "notice_file": "aur_nasdaq.html",
        "notice_sha": "674223cc030e8ef3db63a6306940cbcd3b8c27c568fbbc3dcd311eab7ea0703a",
        "sec_locator": "Introductory Note, lines 110–130 and Item 2.01, lines 149–155",
        "sentence_summary": "Each then-outstanding RTPY Class A ordinary share automatically continued as one Aurora Class A share. Actual redemptions and other instruments have their own treatment.",
        "cash_per_continuing_share_usd": "0", "ratio": "1",
    },
    "DCGO": {
        "id": 632411, "cik": "0001822359", "accession": "0001213900-21-058683",
        "member_sha": "bb09449193a2c64419ea863f31db538d705a8dd5d0d03b8034abefbbeb110bf0",
        "legal_day": "2021-11-05", "first_successor_session": "2021-11-08",
        "old": ("MOTN", "61980M107", "Class A Common Stock"), "unit": "MOTNU",
        "new": ("DCGO", "256086109", "Common Stock"),
        "notice_id": "ECA2021-246", "notice_file": "dcgo_nasdaq.html",
        "notice_sha": "77a531be1da9257c1453c93eb0206c3f01f504f19812bb7821c1152f6970f73e",
        "sec_locator": "Introductory Note, 2.01, 3.03 and Exhibit 3.1 reference",
        "sentence_summary": "Motion remained the issuer and renamed to DocGo. The 424B3 expressly confirms each remaining Motion Class A share was redesignated common and identifies 5,297,097 surviving IPO public shares after redemptions.",
        "cash_per_continuing_share_usd": "0", "ratio": "1",
    },
}


def read_html(path, digest):
    ref = prior.pin(path)
    assert ref["sha256"] == digest
    markup = pool.check_ref(ref).read_bytes()
    doc = " ".join(BeautifulSoup(markup, "html.parser").get_text(separator=" ", strip=True).split())
    return ref, doc


def legal_and_market_evidence(archive):
    issuer_copy, text = read_html(HERE / "sources/aur_issuer_8k.html",
                                  "adb746c141f81f97042d9bd922ddf73bd73cfcd839c67c4965978ba0ae27e47b")
    assert "each of the then issued and outstanding 22,291,089 Class A ordinary shares" in text
    assert "converted automatically, on a one-for-one basis, into a share of Class A common stock" in text
    assert "75,458,911 RTPY" in text and "on November 4, 2021" in text

    extra = existing.archive_filing(archive, "0001822359", "0001213900-22-000293")
    assert extra["form"] == "424B3" and extra["primaryDocument"] == "f424b30122_docgoinc.htm"
    assert extra["member_sha256"] == TERMS["DCGO"]["member_sha"]
    result = {}
    for symbol, term in TERMS.items():
        listing, notice = read_html(HERE / "sources" / term["notice_file"], term["notice_sha"])
        old_symbol, old_cusip, old_class = term["old"]
        new_symbol, new_cusip, new_class = term["new"]
        assert all(item in notice for item in [old_symbol, old_cusip, old_class, new_symbol, new_cusip, new_class])
        issuer = existing.archive_filing(archive, term["cik"], term["accession"])
        assert issuer["member_sha256"] == term["member_sha"]
        assert issuer["reportDate"] == term["legal_day"] and issuer["form"] == "8-K"
        assert "2.01" in issuer["items"].split(",")
        url = f"https://www.sec.gov/Archives/edgar/data/{int(term['cik'])}/{term['accession'].replace('-', '')}/{issuer['primaryDocument']}"
        result[symbol] = {
            "filing_metadata": issuer, "sec_main": url, "sec_locator": term["sec_locator"],
            "rule_readback": term["sentence_summary"],
            "nasdaq_notice_url": f"https://www.nasdaqtrader.com/TraderNews.aspx?id={term['notice_id']}",
            "nasdaq_raw": listing, "cash_per_continuing_share_usd": term["cash_per_continuing_share_usd"],
            "successor_shares_per_old_share": term["ratio"],
        }
    result["AUR"]["company_original"] = issuer_copy
    result["AUR"]["company_url"] = "https://ir.aurora.tech/sec-filings/all-sec-filings/content/0001193125-21-319524/d249044d8k.htm"
    result["DCGO"]["public_redesignation_source"] = {
        "url": "https://www.sec.gov/Archives/edgar/data/1822359/000121390022000293/f424b30122_docgoinc.htm",
        "locators": ["Introductory Note line 83", "Pro forma note (g), line 1610"],
        "filing_metadata": extra, "browser_readback": "SEC rendered public text, inspected before the private replay",
    }
    return result


def common_slot(symbol, seat, term, evidence, frozen_quotes, license_quotes, identity, actions):
    perm = term["id"]
    key = f"SHARADAR:{perm}"
    old_symbol, old_cusip, old_class = term["old"]
    new_symbol, new_cusip, new_class = term["new"]
    assert new_symbol == symbol == seat["membership_ticker"] == identity["ticker"]
    assert seat["security_id"] == key and identity["permaticker"] == str(perm)
    assert identity["secfilings"].endswith("CIK=" + term["cik"])
    assert {old_cusip, new_cusip} == set(identity["cusips"].split())
    assert {old_symbol, term["unit"]} <= set(identity["relatedtickers"].split())
    assert identity["category"] == seat["category_snapshot"] == "Domestic Common Stock Primary Class"
    assert seat["exchange_at_decision"] == identity["exchange"] == "NASDAQ" and identity["currency"] == "USD"
    assert seat["entry_model_status"] == "MODELED_ENTRY_PASSES" and seat["frozen_label_status"] == "action_unresolved"
    assert seat["entry_proof"] == seat["exit_proof"] == "POSITIVE_FROZEN_DAILY_OPEN"

    start, end = [prior.instant(seat[field]) for field in ("entry_at", "exit_at")]
    legal_day = date.fromisoformat(term["legal_day"])
    lower = datetime.combine(legal_day, time.min, NY)
    upper = lower + timedelta(days=1)
    switch = date.fromisoformat(term["first_successor_session"])
    assert start < lower < upper <= datetime.combine(switch, time(9, 30), NY) < end
    assert prior.instant(evidence["filing_metadata"]["acceptanceDateTime"]) <= datetime.now(timezone.utc)

    di, de = [v.date().isoformat() for v in (start, end)]
    assert (di, de) == (DAY_START, DAY_END)
    assert (start, end) == tuple(datetime.combine(date.fromisoformat(d), time(9, 30), NY)
                                 for d in (di, de))
    assert {r["action"] for r in actions} == RULE and len(actions) == len(RULE)
    assert {r["date"] for r in actions if r["action"] != "relation"} == {switch.isoformat()}
    assert {(r["action"], r["contraticker"]) for r in actions if r["action"].startswith("tickerchange")} == {
        ("tickerchangefrom", old_symbol), ("tickerchangeto", new_symbol)}
    assert any(r["action"] == "relation" and r["contraticker"] == term["unit"] and r["date"] == legal_day.isoformat() for r in actions)

    points = []
    for field, day, market_symbol, market_cusip in (("entry", di, old_symbol, old_cusip), ("exit", de, new_symbol, new_cusip)):
        quote = frozen_quotes[perm, day]
        daily = license_quotes[symbol, day]
        assert quote["ticker"] == daily["ticker"] == seat[f"{field}_quote_ticker"] == symbol
        assert pool.open_status(quote) == "POSITIVE_FROZEN_DAILY_OPEN"
        assert Decimal(str(quote["open"])) == Decimal(daily["open"]) == Decimal(seat[f"{field}_open"])
        assert Decimal(str(quote["volume"])) == Decimal(daily["volume"]) == Decimal(seat[f"{field}_daily_volume"]) > 0
        assert Decimal(daily["close"]) == Decimal(daily["closeunadj"]) > 0
        points.append({"side": field, "market_symbol": market_symbol, "market_cusip": market_cusip,
                       "vendor_series": daily, "original_quote_status": pool.open_status(quote)})

    qty = Decimal(seat["modeled_quantity"])
    budget, entry_price, exit_price = [Decimal(seat[f]) for f in ("starting_slot_usd", "entry_open", "exit_open")]
    assert qty == pool.entry_size(entry_price, budget) > 0
    assert Decimal(term["ratio"]) == 1 and Decimal(term["cash_per_continuing_share_usd"]) == 0
    settlement = pool.settled(qty, entry_price, exit_price, Decimal(0), budget)
    for name in ("residual_cash_after_buy", "buy_notional", "buy_fee"):
        assert settlement[name] == Decimal(seat[name])
    return {
        "month": MONTH, "security_id": key, "ticker": symbol, "legal_time_bounds_utc": [
            lower.astimezone(timezone.utc).isoformat(), upper.astimezone(timezone.utc).isoformat()],
        "exchange_successor_session": switch.isoformat(),
        "holding_clocks_utc": [start.isoformat(), end.isoformat()],
        "modeled_public_share": {"before": [old_symbol, old_cusip, old_class], "after": [new_symbol, new_cusip, new_class],
                                 "condition": "Outstanding public ordinary share carried through without a redemption election",
                                 "quantity_before": str(qty), "quantity_after": str(qty)},
        "venue_evidence": evidence, "native_actions": actions, "frozen_seat": seat, "open_quotes": points,
        "modeled_slot_arithmetic_usd_except_return": {k: str(v) for k, v in settlement.items()},
        "return_fraction": str(settlement["return"]),
        "actual_account_fill_or_cash_receipt": None, "original_project_first_receipt": None,
    }


def load_cases(window):
    seats = pool.load_json(window["full_pool_refusal_and_seats"])[MONTH]["unresolved"]
    by_security = {r["security_id"]: r for r in seats}
    censused = pool.group_table(window["raw_05_quotes"], [
        ("permaticker", "in", sorted(t["id"] for t in TERMS.values())),
        ("date", "in", [date.fromisoformat(DAY_START), date.fromisoformat(DAY_END)])],
        ["permaticker", "ticker", "date", "open", "volume", "field_issue_mask", "zero_volume"])
    assert len(censused) == 4
    frozen = {(r["permaticker"], r["date"].isoformat()): r for r in censused}
    licensed, quote_ref = prior.vendor_rows("stocks", ["ticker", "date", "open", "close", "closeunadj", "volume"],
                                            [("ticker", "in", list(TERMS)), ("date", "in", [DAY_START, DAY_END])])
    assert len(licensed) == 4
    quotes = {(r["ticker"], r["date"]): r for r in licensed}
    idrows, id_ref = prior.vendor_rows("tickers", ["ticker", "permaticker", "category", "cusips", "relatedtickers",
                                                  "exchange", "currency", "secfilings"],
                                       [("table", "==", "stocks"), ("ticker", "in", list(TERMS))])
    master = {r["ticker"]: r for r in idrows}
    assert len(master) == len(idrows) == 2
    actions_ref = prior.pin(existing.previous.ACTIONS)
    actions = pool.group_table(actions_ref, [
        ("permaticker", "in", sorted(t["id"] for t in TERMS.values())), ("date", ">=", DAY_START), ("date", "<=", DAY_END)], None)
    sec = existing.previous.handoff.SEC
    with ZipFile(sec) as archive:
        public = legal_and_market_evidence(archive)
    controls = []
    for symbol, term in TERMS.items():
        perm = term["id"]
        controls.append(common_slot(symbol, by_security[f"SHARADAR:{perm}"], term, public[symbol], frozen, quotes, master[symbol],
                                    [r for r in actions if r["permaticker"] == perm]))
    return controls, {"original_seats": window["full_pool_refusal_and_seats"], "original_05_quotes": window["raw_05_quotes"],
                      "licensed_daily_archive": quote_ref, "licensed_identity_archive": id_ref,
                      "native_action_units": actions_ref, "sec_archive_metadata": prior.pin(sec.with_suffix(".zip.meta.json"))}


def replay(window, predecessor, cases, out):
    formal = pool.load_json(window["exact_same_pool_benchmark_input"])
    base = pool.load_json(predecessor["isolated_benchmark"])
    modified = deepcopy(base)
    modified.update(benchmark_id="window44-isolated-aur-dcgo-common-share-continuity",
                    version="window44-aur-dcgo-common-share-v1",
                    source=base["source"] + "; ordinary public share continuity in AUR and DCGO")
    now = datetime.now(timezone.utc)
    current = modified["periods"][prior.SCOPE.index(MONTH)]
    assert prior.instant(current["available_at"]) <= now
    for case in cases:
        sec = case["security_id"]
        assert current["member_gross_returns"][sec] is None
        current["member_gross_returns"][sec] = case["return_fraction"]
    current["available_at"] = now.isoformat()
    additions = {c["security_id"] for c in cases}
    matrix, = [r for r in pool.load_json(window["original_matrix"]) if r["order"] == 44]
    market = pool.load_json(matrix["market_input"])["benchmark_04_input"]
    reports = {}
    for factor, item in matrix["strategies"].items():
        refs = item["files"]
        ledger, posted = [pool.load_json(refs[k]) for k in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == posted
        assert prior.build_report(ledger, market | {prior.BENCH: base}) == pool.load_json(predecessor["original_04"][factor]["isolated_04_report"])
        report = prior.build_report(ledger, market | {prior.BENCH: modified})
        assert report["benchmarks"]["market"] == posted["benchmarks"]["market"]
        assert all(report[k] == posted[k] for k in posted if k not in {"report_id", "benchmark_input_sha256", "benchmarks"})
        assert report["benchmarks"][prior.BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        counts = {}
        for i, month in enumerate(prior.SCOPE):
            expected = additions if month == MONTH else set()
            f, a, b = [packet["periods"][i] for packet in (formal, base, modified)]
            assert f["eligibility"] == a["eligibility"] == b["eligibility"]
            assert f["cost_fraction"] == a["cost_fraction"] == b["cost_fraction"] is None
            assert set(f["member_gross_returns"]) == set(a["member_gross_returns"]) == set(b["member_gross_returns"])
            assert {key for key, value in a["member_gross_returns"].items() if b["member_gross_returns"][key] != value} == expected
            answers = [prior.benchmark_result(prior.BENCH, packet | {"periods": [packet["periods"][i]]},
                                              ledger, posted["valuations"][i:i + 2])
                       for packet in (formal, base, modified)]
            assert all(result["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" for result in answers)
            sf, sa, sb = [set(result["missing_members"]) for result in answers]
            assert sb == sa - expected and expected <= sf
            counts[month] = {"formal": len(sf), "isolation_before": len(sa), "isolation_after": len(sb), "added_labels": sorted(expected)}
        totals = {k: sum(row[k] for row in counts.values()) for k in ("formal", "isolation_before", "isolation_after")}
        assert totals == {"formal": 195, "isolation_before": 178, "isolation_after": 176}
        reports[factor] = {"readback": prior.save(out / f"{factor}_04_READBACK.json", report),
                           "native_formal_report": refs["04_report.json"], "counts": counts, "totals": totals}
    assert set(reports) == {"Mom12m", "AssetGrowth"}
    return reports, prior.save(out / "ISOLATED_BENCHMARK.json", modified)


def run(out):
    base_path = HERE.parent / "iec_ravn_nextnav/run-moderator-001/RESULT.json"
    volume_path = HERE.parent / "volume_119_opening_triage/run-moderator-001/RESULT.json"
    base = pool.load_json({"path": str(base_path), "sha256": "a23a08318bedfd48069c88e20a485a629d6b22ec4b57548294f565f59a5cf731"})
    evidence = pool.load_json({"path": str(volume_path), "sha256": "05013f8bf71feab1907389c0b68217ad84e0f41a2be3dfedb837eb06993d967c"})
    window = pool.load_json(evidence["original_window"])
    cases, inputs = load_cases(window)
    reports, overlay = replay(window, base, cases, out)
    return {
        "status": "ORIGINAL_04_TWO_RESEARCH_ONLY_COMMON_CONTINUATIONS_REPLAYED",
        "scope": "Frozen domestic primary common class and original 04 cash/fee rounding, isolated retrospective model",
        "formal_gaps": 195, "formal_rows_added": 0, "isolated_gaps_before": 178, "isolated_gaps_after": 176,
        "complete_same_pool_result": None, "new_isolated_labels": cases, "original_04": reports,
        "original_qualification_or_ranking_changed": False, "strategy_or_ranking_computation_run": False,
        "scope_limits": {
            "market_data": "Existing licensed, join-pinned daily row for original model. No historical auction volume, broker fill, or account cash evidence asserted.",
            "SLGC": "Additional diagnostic held out. Nasdaq ECA2021-192 confirms 2021-09-02 venue switch. Original entry is 2021-09-01 13:30 UTC on the legal calendar date. Precise legal time compared to original entry remains unproved.",
            "DCGO_download": "Original SEC main body and 424B3 viewed via web. Direct SEC main-body HTTP retrieval returned 403; primary text readback and official cached local metadata retained.",
        },
        "inputs": inputs | {"original_window": evidence["original_window"], "baseline_178": prior.pin(base_path),
                            "frozen_formal": window["exact_same_pool_benchmark_input"], "prior_isolated": base["isolated_benchmark"]},
        "isolated_benchmark": overlay,
    }


if __name__ == "__main__":
    label, = sys.argv[1:]
    if not re.fullmatch(r"run-[A-Za-z0-9-]+", label):
        raise SystemExit("Supply a fresh private run-NAME.")
    out = HERE / label
    out.mkdir()
    print(json.dumps(prior.save(out / "RESULT.json", run(out)), ensure_ascii=False))
