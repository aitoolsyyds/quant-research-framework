"""Audit fifteen unavailable returns and replay the FBSS holder scenario through original 04."""

from collections import Counter
from copy import deepcopy
import csv
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
sys.path[:0] = [str(SELECTION / "wave30"), str(SELECTION / "wave31")]
import merger_reconstruction as original
from audit_spinoff import ARCHIVE, MONTHS, OPEN_OK, vendor_rows


SEALED = {
    "wave21/selected_window_seats.csv": "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325",
    "wave21/comparison.json": "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7",
    "wave32/moderator_04/ISOLATED_BENCHMARK.json": "e4accbd1877c12c564686d732e22c222825f10cd09cc23e633ae8621aac1bd1b",
}
KIND = original.KIND
FBSS = "SHARADAR:196375"
VABK_HISTORY = ["2021-03-11", "2021-03-12", "2021-03-15", "2021-03-16", "2021-03-19",
                "2021-03-22", "2021-03-23", "2021-03-24", "2021-03-25", "2021-03-30"]


def date_range(symbols, start, end):
    return [("ticker", "in", symbols), ("date", ">=", start), ("date", "<=", end)]


def physical(remaining, terms):
    symbols = sorted(set(terms) | {successor for info in terms.values() for successor in info["successor"]})
    identities, ticker_ref = vendor_rows("tickers", ["ticker", "permaticker", "name", "category", "cusips",
                                                     "exchange", "lastpricedate"],
                                        [("ticker", "in", symbols), ("table", "==", "stocks")])
    actions, action_ref = vendor_rows("actions", ["ticker", "date", "action", "contraticker", "value"],
                                     [date_range(list(terms), "2021-01-04", "2021-04-01"),
                                      [("ticker", "in", ["AYTU", "OCSL", "ADNH", "VABK"]),
                                       ("action", "in", ["split", "exchangefrom", "exchangeto"]),
                                       ("date", ">=", "2021-03-01")]])
    fields = ["ticker", "date", "open", "volume", "close", "closeunadj", "lastupdated"]
    endpoints = sorted({row[k][:10] for row in remaining for k in ("entry_at", "exit_at")})
    quotes, quotes_ref = vendor_rows("stocks", fields, [[("ticker", "in", symbols), ("date", "in", endpoints)],
                                                      date_range(["VABK"], "2021-03-01", "2021-04-05")])
    identity = {row["ticker"]: row for row in identities}
    price = {(row["ticker"], row["date"]): row for row in quotes}
    assert len(identity) == len(identities) and len(price) == len(quotes)
    audit = []
    for seat in remaining:
        month, old = seat["score_month"], seat["membership_ticker"]
        details = terms[old]
        entry, exit_ = (seat[k][:10] for k in ("entry_at", "exit_at"))
        entry_quote = price[old, entry]
        assert seat["security_id"] == "SHARADAR:" + identity[old]["permaticker"]
        assert Decimal(entry_quote["open"]) == Decimal(seat["entry_open"]) > 0
        assert Decimal(entry_quote["volume"]) == Decimal(seat["entry_daily_volume"]) > 0
        assert price.get((old, exit_)) is None and seat["exit_proof"] == "NO_FROZEN_EXACT_OPEN_ROW"
        audit.append({"month": month, "security_id": seat["security_id"], "ticker": old,
                      "entry_at": seat["entry_at"], "exit_at": seat["exit_at"], "old_open_probe": None,
                      "original_label_status": seat["frozen_label_status"], "old_identity": identity[old],
                      "entry_archive_quote": entry_quote,
                      "events": sorted((a for a in actions if a["ticker"] == old and entry <= a["date"] <= exit_),
                                       key=lambda item: (item["date"], item["action"])),
                      "successor_probe": [{"symbol": successor, "identity": identity.get(successor),
                                           "archive_endpoint": price.get((successor, exit_)),
                                           "scale_and_venue_events": sorted((a for a in actions if a["ticker"] == successor
                                                                            and a["action"] in {"split", "exchangefrom", "exchangeto"}),
                                                                           key=lambda item: (item["date"], item["action"]))}
                                          for successor in details["successor"]],
                      "finding": details["finding"], "exact_missing_evidence": details["missing"],
                      "official_and_corroborating_sources": details["sources"], "formal_return": None})
    return audit, price, {"license": original.ref(ARCHIVE / "DATA_HANDOFF.md"), "ticker": ticker_ref,
                          "actions": action_ref, "quotes": quotes_ref}


def fbss_scenario(seat, audit, price):
    assert audit["old_identity"]["cusips"] == "312059108"
    probe, = audit["successor_probe"]
    assert (probe["identity"]["permaticker"], probe["identity"]["cusips"]) == ("187367", "928031103")
    actions = {(a["date"], a["action"], a["contraticker"]): a["value"] for a in audit["events"]}
    ratio = Decimal(actions["2021-03-31", "acquisitionstock", "VABK"])
    dividend = Decimal(actions["2021-03-11", "dividend", "N/A"])
    assert ratio == Decimal("0.675") and dividend == Decimal("0.125")
    assert {action for _, action, _ in actions} == {"dividend", "acquisitionby", "acquisitionstock", "delisted"}
    entry, expiry = map(datetime.fromisoformat, (seat["entry_at"], seat["exit_at"]))
    effective = datetime.fromisoformat("2021-04-01T00:01:00-04:00")
    assert effective < expiry and expiry.astimezone(timezone.utc).isoformat() == "2021-04-01T13:30:00+00:00"
    last_bars = sorted((bar for (ticker, day), bar in price.items() if ticker == "VABK"
                        and entry.date().isoformat() <= day < effective.date().isoformat()), key=lambda bar: bar["date"])
    active = [bar for bar in last_bars if Decimal(bar["volume"]) > 0][-10:]
    assert [bar["date"] for bar in active] == VABK_HISTORY
    no_trade = [bar["date"] for bar in last_bars if bar["date"] >= active[0]["date"] and Decimal(bar["volume"]) == 0]
    assert no_trade == ["2021-03-17", "2021-03-18", "2021-03-26", "2021-03-29", "2021-03-31"]
    successor_endpoint = price["VABK", "2021-04-01"]
    assert Decimal(successor_endpoint["volume"]) > 0
    closes = [Decimal(bar["closeunadj"]) for bar in active]
    assert all(value > 0 for value in closes) and all(bar["close"] != bar["closeunadj"] for bar in active)
    average = sum(closes) / Decimal(len(closes))
    budget, opening, original_notional, entry_cost = (Decimal(seat[k]) for k in
                                                      ("starting_slot_usd", "entry_open", "buy_notional", "buy_fee"))
    quantity = original.model.entry_size(opening, budget)
    fraction = quantity * ratio
    assert quantity == Decimal(seat["modeled_quantity"]) == Decimal("0.018554") and 0 < fraction < 1
    assert original.model.cents(opening * quantity) == original_notional and entry_cost == 0
    cents = original.model.cents
    fractional_cash = cents(fraction * average)
    dividend_cash = cents(quantity * dividend)
    gross_end = budget - original_notional + fractional_cash + dividend_cash
    gross_return = gross_end / budget - 1
    one_share_cash = cents(ratio * average)
    one_share_dividend = cents(dividend)
    one_share_fee = cents(opening / Decimal(1000))
    return {"company_action_effective_at": effective.isoformat(), "horizon": expiry.isoformat(),
            "exact_vendor_unadjusted_average": str(average), "contributing_bars": active,
            "zero_volume_sessions_excluded_by_contract": no_trade, "last_active_day_before_merger": active[-1]["date"],
            "otc_horizon_bar_not_used": successor_endpoint, "distribution_per_old_share_usd": str(dividend),
            "whole_share_reference_case": {"old_registered_shares": 1, "raw_entry_price_usd": str(opening),
                                          "old_entry_fee_usd": str(one_share_fee), "new_whole_shares": 0,
                                          "modeled_cil_receivable_usd": str(one_share_cash),
                                          "modeled_old_dividend_usd": str(one_share_dividend),
                                          "modeled_return_net": str((one_share_cash + one_share_dividend) /
                                                                    (opening + one_share_fee) - 1)},
            "separate_holder_virtual_seat_scenario": {"premise": "Treat the fractional benchmark exposure as a separate holder for an isolated pricing sensitivity. An actual holder allocation is unknown.",
                                                      "old_exposure": str(quantity), "successor_fraction": str(fraction),
                                                      "budget_usd": str(budget), "modeled_entry_fee_usd": str(entry_cost),
                                                      "modeled_cil_receivable_usd": str(fractional_cash),
                                                      "unrounded_old_dividend_usd": str(quantity * dividend),
                                                      "modeled_old_dividend_cents_usd": str(dividend_cash),
                                                      "modeled_ending_value_usd": str(gross_end - entry_cost),
                                                      "benchmark_model_gross_return": str(gross_return)},
            "actual_cash_receipt": None, "exchange_agent_fractional_price_confirmed": False,
            "official_member_return": None}


def native_04(previous, comparison, candidate, now):
    packet = deepcopy(previous)
    packet.update(benchmark_id="wave33-isolated-fbss-fraction-receivable-scenario", version="wave33-isolated-research-v1",
                  source="Wave32 isolated packet and FBSS separate-holder receivable sensitivity priced from historical vendor closes")
    mark = candidate["separate_holder_virtual_seat_scenario"]
    assert packet["periods"][2]["member_gross_returns"][FBSS] is None
    packet["periods"][2]["member_gross_returns"][FBSS] = mark["benchmark_model_gross_return"]
    assert Decimal(mark["modeled_entry_fee_usd"]) == 0
    for period in packet["periods"]:
        period["available_at"] = now
    target = SELECTION.parent / "portal/performance.py"
    spec = spec_from_file_location("wave33_native_performance", target)
    native = module_from_spec(spec)
    sys.path.insert(0, str(target.parent))
    spec.loader.exec_module(native)
    assert Path(native.__file__) == target and packet["scope"] == "historical_research_only"
    market = original.read(SELECTION / "wave20/run/202012-202101-202102/market_benchmark.json")["benchmark_04_input"]
    reports, overview = {}, {}
    for strategy, binding in comparison["original_strategy_reports"].items():
        ledger = original.model.load_json(binding["04_input_ref"])
        baseline = original.model.load_json(binding["report_ref"])
        assert native.build_report(ledger, market) == baseline
        wave32 = native.build_report(ledger, {**market, KIND: previous})
        wave33 = native.build_report(ledger, {**market, KIND: packet})
        changed = {key for key in wave33 if wave33[key] != wave32[key]}
        assert changed <= {"report_id", "benchmark_input_sha256", "benchmarks"}
        assert wave33["benchmarks"]["market"] == baseline["benchmarks"]["market"]
        counts = []
        for i, month in enumerate(MONTHS):
            before, after = [native.benchmark_result(KIND, {**source, "periods": [source["periods"][i]]},
                                                     ledger, baseline["valuations"][i:i+2]) for source in (previous, packet)]
            removed = {FBSS} if month == "202102" else set()
            assert set(before["missing_members"]) - removed == set(after["missing_members"])
            counts.append([len(before["missing_members"]), len(after["missing_members"])])
        assert counts == [[10, 10], [12, 12], [11, 10]]
        assert wave33["benchmarks"][KIND]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        assert "cumulative_net_return_pct" not in wave33["benchmarks"][KIND]
        reports[strategy] = wave33
        overview[strategy] = {"period_gaps": counts, "archived_report": binding["report_ref"],
                              "changed_report_fields": sorted(changed), "quarterly_same_pool_return": None}
    assert set(reports) == {"Mom12m", "AssetGrowth"}
    return packet, reports, {"original_entry": original.ref(target), "strategies": overview}


def main(mode):
    refs = {path: original.ref(SELECTION / path) for path in SEALED}
    assert all(refs[path]["sha256"] == digest for path, digest in SEALED.items())
    comparison = original.read(Path(refs["wave21/comparison.json"]["path"]))
    assert comparison["selected_window"]["unknown_seats"] == 68
    assert comparison["selected_window"]["frozen_mother_seat_months"] == 7899
    with (SELECTION / "wave21/selected_window_seats.csv").open(newline="", encoding="utf-8") as stream:
        seats = {(row["score_month"], row["security_id"]): row for row in csv.DictReader(stream)}
    previous = original.read(SELECTION / "wave32/moderator_04/ISOLATED_BENCHMARK.json")
    unresolved = [seats[month, security] for month, period in zip(MONTHS, previous["periods"], strict=True)
                  for security, value in period["member_gross_returns"].items() if value is None]
    counts = Counter(row["frozen_label_status"] for row in unresolved)
    assert counts == {"action_unresolved": 12, "missing_quote": 3, "valid": 18}
    target = [row for row in unresolved if row["frozen_label_status"] in {"action_unresolved", "missing_quote"}]
    terms_path = HERE / "seat_evidence.json"
    terms = original.read(terms_path)
    assert len(target) == len({row["membership_ticker"] for row in target}) == len(terms) == 15
    assert set(terms) == {row["membership_ticker"] for row in target}
    assert all(row["entry_proof"] == OPEN_OK for row in target)
    audit, prices, vendor = physical(target, terms)
    seat, = (row for row in target if row["security_id"] == FBSS)
    observation, = (row for row in audit if row["security_id"] == FBSS)
    candidate = fbss_scenario(seat, observation, prices)
    first_result = HERE / "RESULT.json"
    now = datetime.now(timezone.utc).isoformat() if mode == "stage" else original.read(first_result)["at"]
    packet, reports, readbacks = native_04(previous, comparison, candidate, now)
    refs["seat_evidence"] = original.ref(terms_path)
    for name, artifact in (("ISOLATED_BENCHMARK.json", packet), ("ORIGINAL_04_READBACK.json", reports)):
        if mode == "stage":
            original.write(HERE / name, artifact)
        else:
            assert original.read(HERE / name) == artifact, f"Isolated output drift: {name}"
    result = {"status": "FIFTEEN_EXACT_SEATS_REVIEWED_FBSS_ISOLATED_ONLY_REPLAYED", "at": now,
              "scope_counts": dict(counts), "formal_unknown_before_and_after": [68, 68], "formal_increment": 0,
              "isolated_unknown_before_and_after": [33, 32], "frozen_seats_or_eligibility_changed": False,
              "venue_restrictions_preserved": True, "input_refs": refs, "licensed_vendor_archive": vendor,
              "per_seat": audit, "fbss": candidate, "original_04": readbacks,
              "outputs": [original.ref(HERE / file) for file in ("ISOLATED_BENCHMARK.json", "ORIGINAL_04_READBACK.json")]}
    if mode == "stage":
        original.write(first_result, result)
    else:
        assert original.read(first_result) == result, "Recomputed seat evidence drift"
    print(result["status"], result["isolated_unknown_before_and_after"], result["formal_unknown_before_and_after"])


if __name__ == "__main__":
    assert sys.argv[1:] in (["stage"], ["verify"])
    with localcontext() as context:
        context.prec = 48
        main(sys.argv[1])
