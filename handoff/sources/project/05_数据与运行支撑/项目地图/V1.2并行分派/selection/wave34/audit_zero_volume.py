"""Audit exact frozen zero-volume endpoints without modifying any benchmark or prior receipt."""

from collections import Counter
import csv
from datetime import datetime
from decimal import Decimal
import gzip
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
S = HERE.parent
sys.path[:0] = [str(S / "wave22"), str(S / "wave31")]
import verify_open_gaps as earlier
from audit_spinoff import ARCHIVE, vendor_rows


PINS = {
    "wave33/RESULT.json": "b0f10b44395133dcc8c64a33c8717682d3e6cd6934d5599402d22d179d53d58a",
    "wave33/ISOLATED_BENCHMARK.json": "cf79d0a7fc31c5101c822c993330d00ef26869527f5320e48b27ee431ae77367",
    "wave33/ORIGINAL_04_READBACK.json": "50272757e81a314f94b5d29ce3fbfb209985790a248479685a076d011a6f4b24",
    "wave22/identities.json": "0f5b8517920c88d28abed9b36e5d64a4fbf8d40ee99efa67e2102266edb78748",
    "wave22/public_capture.json": "5012a17dab5977c4eeeb90ed0d197589d63720ba8cc58adba4fce0b3d92577f4",
    "wave22/nyse_retry.json": "2579186ea563993ee4f6818270579b87f65d0ad2569cc31bedb29d35eefac086",
    "wave22/review.json": "a908357205c2f9464ef58a57a3ea43489442ac72cd11f4ba7eacbf9e3d598e05",
    "wave21/comparison.json": "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7",
    "wave21/selected_window_seats.csv": "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325",
    "wave14/review.json": "2028f37f188b126c18b7d40f2b0eb58977b1b2345da6a6b4681f6147d4314501",
    "wave11/cash_policy.json": "bbcaa3dea43085bf1181b77a1231c28f5eb1e0a8b3b9641d44d917bf642fe3f4",
}
EXTRA_IDENTITY_SOURCES = {
    "HVBC": ["https://nasdaqtrader.com/TraderNews.aspx?id=ECA2023-349"],
    "PAICU": ["https://www.sec.gov/Archives/edgar/data/1810560/000121390021033574/f10q0321_petraacquisition.htm",
              "https://www.sec.gov/Archives/edgar/data/1810560/000121390022002152/ea154019-8k_revelation.htm"],
    "CRSAU": ["https://www.sec.gov/Archives/edgar/data/1723648/000119312521008635/d104135dex991.htm"],
    "VINCU": ["https://www.sec.gov/Archives/edgar/data/1796129/000119312521106327/d81954d424b3.htm",
              "https://www.sec.gov/Archives/edgar/data/1796129/000119312521106316/d81863d8k.htm"],
    "MFCO": ["https://www.sec.gov/Archives/edgar/data/716688/000071668807000011/news050407.pdf",
             "https://www.sec.gov/Archives/edgar/data/716688/000071668819000002/MFC-8K-2019-05.htm"],
    "PARF": ["https://www.prnewswire.com/news-releases/paradise-inc-announces-letter-to-shareholders-301094988.html",
             "https://www.prnewswire.com/news-releases/paradise-inc-announces-final-distribution-to-shareholders-301445128.html"],
}
VINCU_CLOSE = {"2021-03-01": ("30.90", "https://www.sec.gov/Archives/edgar/data/1796129/000119312521089563/d132337d10k.htm"),
               "2021-04-01": ("27.00", "https://www.sec.gov/Archives/edgar/data/1796129/000119312521106327/d81954d424b3.htm")}
LOCAL_ZONE = ZoneInfo("America/New_York")
SIDES = ("entry", "exit")


def sealed(path):
    return earlier.read(S / path)


def frozen_records():
    previous = sealed("wave33/RESULT.json")
    packet = sealed("wave33/ISOLATED_BENCHMARK.json")
    assert previous["formal_unknown_before_and_after"] == [68, 68] and previous["isolated_unknown_before_and_after"] == [33, 32]
    with (S / "wave21/selected_window_seats.csv").open(newline="", encoding="utf-8") as stream:
        original = {(row["score_month"], row["security_id"]): row for row in csv.DictReader(stream)}
    records = [original[month, name] for month, period in zip(("202012", "202101", "202102"), packet["periods"], strict=True)
               for name, value in period["member_gross_returns"].items() if value is None]
    assert len(original) == 7899 and len(records) == 32
    chosen = [row for row in records if row["frozen_label_status"] == "valid"]
    assert len(chosen) == 18 and len({row["security_id"] for row in chosen}) == 9
    return chosen


def archive(syms):
    bars, pin = vendor_rows("stocks", ["ticker", "date", "open", "high", "low", "close", "closeunadj", "volume", "lastupdated"],
                           [("ticker", "in", sorted(syms)), ("date", ">=", "2020-12-01"), ("date", "<=", "2021-04-30")])
    flags, action_pin = vendor_rows("actions", ["ticker", "date", "action", "contraticker", "value"],
                                   [("ticker", "in", sorted(syms)), ("date", ">=", "2020-12-01"), ("date", "<=", "2021-04-30")])
    grid = {(row["ticker"], row["date"]): row for row in bars}
    assert len(bars) == len(grid)
    grouped = {ticker: sorted((row for row in bars if row["ticker"] == ticker and Decimal(row["volume"]) > 0),
                             key=lambda row: row["date"]) for ticker in syms}
    return grid, grouped, flags, {"prices": pin, "actions": action_pin, "license": earlier.file_ref(ARCHIVE / "DATA_HANDOFF.md")}


def missing_qualified_proof(identity, side, also_missing):
    requirement = "同 CUSIP 当日 Nasdaq Opening Cross 或按冻结规则合格的首笔，含事件与传播时间、成交规模、条件及未被撤销的序列。"
    if identity["venue"] == "OTC_PINK":
        return "先裁定冻结 Nasdaq 普通股资格和该席可用场所。若批准场外退出，需精确 CUSIP 与时段的场外开盘成交、价格和数量。"
    if identity["class"] == "unit":
        requirement += " 另外确认该类历史单位获准纳入和结算，保持与同名普通股及次年代码分开。"
    if side == "exit" and not also_missing:
        requirement += " 有原模型持仓，仍需真实可估值的退出或权利证据。"
    return requirement


def analyze():
    refs = {name: earlier.file_ref(S / name, digest) for name, digest in PINS.items()}
    records = frozen_records()
    source = sealed("wave21/comparison.json")
    trusted = sealed("wave14/review.json")
    identities_all = sealed("wave22/identities.json")
    identities = {row["security_id"].split(":")[1]: identities_all[row["security_id"].split(":")[1]] for row in records}
    frozen, members, targets, master, frozen_refs = earlier.frozen_sources(source, records, trusted)
    one_month = earlier.verify_labels_and_rank(source, records, members, targets)
    with gzip.open(earlier.bound_path(frozen_refs["calendar"]), "rt", encoding="utf-8") as stream:
        calendar = {r["session_date"]: datetime.fromisoformat(r["open"]) for r in csv.DictReader(stream)
                    if r["session_date"] in earlier.TARGET_DAYS}
    assert len(calendar) == 4 and all((value.astimezone(LOCAL_ZONE).hour, value.astimezone(LOCAL_ZONE).minute) == (9, 30)
                                      for value in calendar.values())
    catalogue, kibot, kibot_refs = earlier.catalogue_proof(trusted, identities)
    assert {symbol for symbol, _ in kibot} == {"TMTSU"}
    assert len(kibot) == len({key[1] for key in kibot}) == 3 and len({item["ref"]["sha256"] for item in kibot.values()}) == 1
    reports, _, public_refs = earlier.public_sources()
    symbols = {identity["symbol"] for identity in identities.values()} | {row["membership_ticker"] for row in records}
    bars, active, actions, archive_refs = archive(symbols)
    probes_file = HERE / "NASDAQ_PUBLIC_PROBES.json"
    probes = earlier.read(probes_file)
    assert len(probes["public_rss"]) == 8 and all(row["validated_rss"] and row["rows_matching_requested_event_date"] > 0
                                                  for row in probes["public_rss"])
    assert len(probes["public_itch_directories"]) == 3 and all(row["status"] == 200 and row["public_links"] > 0
           and not any(row["matching_target_date_links"].values()) for row in probes["public_itch_directories"])
    status_by_day = {day: [row for row in probes["public_rss"] if row["date"] == day.replace("-", "")]
                     for day in earlier.TARGET_DAYS}
    assert all(len(rows) == 2 for rows in status_by_day.values())
    policy = sealed("wave11/cash_policy.json")
    assert policy["policy_status"] == "PENDING_POLICY_DECISION_RESEARCH_COUNTERFACTUAL"
    zero_unique, per_seat = {}, []
    for seat in records:
        sid, month = seat["security_id"], seat["score_month"]
        native = sid.split(":")[1]
        identity = identities[native]
        symbol = identity["symbol"]
        assert identity["cusip"] in master[native]["cusips"].split()
        assert Decimal(one_month[month][sid]["forward_return"]) == Decimal(seat["frozen_label_return"])
        assert seat["direct_02_target_memberships"] == []
        endpoint_rows = {}
        missing_sides = [side for side in SIDES if seat[side+"_proof"] == "NONPOSITIVE_FROZEN_DAILY_VOLUME"]
        assert missing_sides
        for side in SIDES:
            day = seat[side+"_at"][:10]
            typed = frozen[int(native), day]
            alias = seat[side+"_quote_ticker"]
            raw = bars[alias, day]
            assert (datetime.fromisoformat(seat[side+"_at"]) == calendar[day]
                    and alias == typed["ticker"] == seat["membership_ticker"]
                    and Decimal(raw["open"]) == Decimal(str(typed["open"])) == Decimal(seat[side+"_open"])
                    and Decimal(raw["volume"]) == Decimal(str(typed["volume"])) == Decimal(seat[side+"_daily_volume"])
                    and earlier.quote_state(typed) == seat[side+"_proof"])
            is_zero = side in missing_sides
            endpoint = {"date": day, "scheduled_open_utc": calendar[day].isoformat(), "frozen_quote": typed,
                        "licensed_daily_bar": raw, "is_missing_open": is_zero}
            if is_zero:
                day_reports = [r for r in reports if r["date"] == day.replace("-", "")]
                assert Counter(r["family"] for r in day_reports) == {"FINRA": 2, "NYSE": 5}
                hits = earlier.daily_matches(reports, symbol, day)
                alias_hits = earlier.daily_matches(reports, alias, day) if alias != symbol else []
                status = [item for row in status_by_day[day] for item in row["target_matches"]
                          if item["IssueSymbol"] in {symbol, alias}]
                prior = next((row for row in reversed(active[alias]) if row["date"] < day), None)
                later = next((row for row in active[alias] if row["date"] > day), None)
                assert prior and later and len({Decimal(raw[field]) for field in ("open", "high", "low", "close")}) == 1
                assert Decimal(raw["open"]) == Decimal(prior["close"]) and Decimal(raw["volume"]) == 0
                confirmed_close = None
                if symbol == "VINCU":
                    close, url = VINCU_CLOSE[day]
                    assert Decimal(raw["open"]) == Decimal(close)
                    confirmed_close = {"amount": close, "source": url, "context": "Issuer says closing price."}
                assert not [v for (symbol_, _), item in kibot.items() if symbol_ == symbol
                            and (v := item["daily_dates_in_scope"].get(day))], "Review any actual exact-date Kibot discovery"
                endpoint.update(indication_equals_prior_positive_volume_close=True,
                                previous_positive_session_diagnostic_only=prior, later_positive_session_diagnostic_only=later,
                                issuer_reference_close=confirmed_close, target_symbol_scoped_daily_hits=hits,
                                vendor_alias_scoped_daily_hits=alias_hits, same_date_scope_reports=[r["facility"] for r in day_reports],
                                nasdaq_halt_or_resume_target_matches=status,
                                eligible_actual_open_price=None, eligible_actual_open_volume=None)
                old = zero_unique.setdefault((sid, day), endpoint.copy())
                assert old == endpoint
                endpoint["exact_missing_evidence"] = missing_qualified_proof(identity, side, "entry" in missing_sides)
            endpoint_rows[side] = endpoint
        by_venue = identity["venue"] == "OTC_PINK"
        entry_has_no_positive_quote = "entry" in missing_sides
        no_entry_blockers = (["先裁定原 Nasdaq 证券资格与实际 OTC Pink 场所的冲突。"] if by_venue else [])
        if entry_has_no_positive_quote:
            no_entry_blockers.extend(["没有覆盖所需原入场窗口的原始未成交回执或完整交易状态。",
                                      "原留现金政策仅为待批准研究反事实。"])
        else:
            no_entry_blockers.append("冻结入场已进入模型持仓，期末缺报价不能追记成未开仓现金。")
        per_seat.append({"score_month": month, "security_id": sid, "historical_symbol": symbol,
                         "canonical_vendor_alias": seat["membership_ticker"], "historical_cusip": identity["cusip"],
                         "security_class": identity["class"], "historical_venue_evidence": identity["venue"],
                         "identity_sources": identity["sources"] + EXTRA_IDENTITY_SOURCES.get(symbol, []),
                         "frozen_membership": members[month, sid], "frozen_label_status": seat["frozen_label_status"],
                         "frozen_label_diagnostic_only": seat["frozen_label_return"],
                         "root_model_entry_status": seat["entry_model_status"], "missing_sides": missing_sides,
                         "endpoints": endpoint_rows, "no_entry_cash_evidence_gap": no_entry_blockers,
                         "no_entry_cash_candidate": None, "strict_member_return": None})
    assert len(zero_unique) == 17
    assert all(not row["target_symbol_scoped_daily_hits"] and not row["vendor_alias_scoped_daily_hits"]
               and not row["nasdaq_halt_or_resume_target_matches"] for row in zero_unique.values())
    counts = Counter(side for row in per_seat for side in row["missing_sides"])
    assert counts == {"entry": 12, "exit": 13}
    cohorts = Counter(("otc_venue_conflict" if row["historical_venue_evidence"] == "OTC_PINK"
                       else "nasdaq_units" if row["security_class"] == "unit" else "nasdaq_common") for row in per_seat)
    assert cohorts == {"otc_venue_conflict": 6, "nasdaq_units": 9, "nasdaq_common": 3}
    return {"status": "EXACT_18_ZERO_VOLUME_SEATS_READ_BACK_NO_ADMISSIBLE_CANDIDATE", "checked_at": probes["at"],
            "frozen_qualifying_membership_seats": 7899, "formal_unresolved": 68, "formal_increment": 0,
            "wave33_isolated_unresolved_under_fbss_assumption": 32, "new_isolated_benchmark_inputs": 0,
            "reviewed_seats": len(per_seat), "unique_permanent_ids": len(identities), "distinct_zero_endpoints": len(zero_unique),
            "entry_and_exit_gap_counts": dict(counts), "both_endpoints_zero_seats": sum(len(r["missing_sides"]) == 2 for r in per_seat),
            "seats_by_venue_and_instrument": dict(cohorts), "all_17_raw_daily_bars_flat_at_prior_positive_session_close": True,
            "proven_positive_qualified_open_candidates": 0, "eligible_unopened_cash_candidates": 0,
            "formal_cash_rule_status": policy["policy_status"], "scoped_daily_report_totals": dict(Counter(row["family"] for row in reports)),
            "source_boundaries": {"sale_volume": "The seven reports per day cover their own scoped reported transactions only.",
                                  "rss": "Eight historical queries returned real events outside these symbols. Their absence cannot establish a full-session trading or no-opening state.",
                                  "licensed_daily": "Adjacent prices and counts are diagnostics. The pattern is consistent with carry-forward, but does not establish provider logic or actual daily no trading.",
                                  "worksheet": "No original fund report, 04 input, position, venue rule or policy was changed."},
            "license_sources": archive_refs, "licensed_in_window_actions": actions, "kibot_catalogue": catalogue,
            "public_nasdaq_probe": earlier.file_ref(probes_file), "pinned_inputs": {**refs, **frozen_refs, **public_refs, **kibot_refs},
            "per_seat": per_seat}


def main():
    assert __debug__ and sys.argv[1:] in (["stage"], ["verify"])
    result = analyze()
    receipt = HERE / "RESULT.json"
    if sys.argv[1] == "stage":
        with receipt.open("x", encoding="utf-8") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2, allow_nan=False)
            stream.write("\n")
    assert earlier.read(receipt) == result
    print(json.dumps({"status": result["status"], "seats": result["reviewed_seats"],
                      "endpoints": result["distinct_zero_endpoints"], "receipt": earlier.file_ref(receipt)}))


if __name__ == "__main__":
    main()
