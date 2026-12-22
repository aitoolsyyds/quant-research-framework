"""Reprice two pinned corporate-action legs and recheck the unchanged 04 gate."""
from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal as D, localcontext
from hashlib import file_digest
import csv
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
LANES = SELECTION.parent
ROOT = HERE.parents[4]
ORIGINAL = SELECTION / "wave20_next_disjoint_window_candidate/run-002/RESULT.json"
ORIGINAL_SHA = "5358238cadd4d9ee8657f307373d1c6d61011aa73f516c4e7d04fd9fe654e3fc"
SCOPE = ("202108", "202109", "202110")
BENCH = "eligible_universe_equal_weight"
CASES = {
    "202109": ("ZD", 196366, "CCSI", 636398, "2021-10-08", D(1)),
    "202110": ("BLUE", 195100, "TSVT", 636616, "2021-11-05", D(20)),
}
VENDOR_RATIO = D("0.33333")
AUXILIARY = {"listed", "namechangefrom", "namechangeto", "tickerchangefrom", "tickerchangeto"}
sys.path[:0] = [str(SELECTION / "wave21"), str(SELECTION / "wave31"), str(LANES / "portal")]

import same_pool as pool
from audit_spinoff import ARCHIVE, vendor_rows
from performance import benchmark_result, build_report, instant


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(stream, "sha256").hexdigest()}


def save(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    return pin(path)


def source_date(day):
    return date.fromisoformat(day).strftime("%m/%d/%Y")


def validate_kibot(parent, child, quotes):
    kiosk = ARCHIVE.parent / "纳斯达克免费数据获取_2026-11-30/raw/kibot/raw"
    matches = []
    for symbol in (parent, child):
        source = kiosk / f"{symbol}.csv"
        with source.open(newline="") as stream:
            opens = {row[0]: row[1] for row in csv.reader(stream)}
        for quote in quotes:
            if quote["ticker"] == symbol:
                assert D(opens[source_date(quote["date"])]) == D(quote["open"])
                matches.append({"ticker": symbol, "exchange_session_date": quote["date"], "source": pin(source)})
    return matches


def replay_seat(month, seat, quote_ref):
    parent, pid, child, cid, ex, scale = CASES[month]
    enter, exit_ = (date.fromisoformat(seat[k][:10]) for k in ("entry_at", "exit_at"))
    assert enter < date.fromisoformat(ex) < exit_
    assert seat["frozen_label_status"] == "action_unresolved" and seat["entry_model_status"] == "MODELED_ENTRY_PASSES"
    assert seat["security_id"] == f"SHARADAR:{pid}" and seat["membership_ticker"] == parent
    identity, identity_ref = vendor_rows("tickers", ["ticker", "permaticker", "cusips", "exchange", "relatedtickers"],
                                         [("table", "==", "stocks"), ("ticker", "in", [parent, child])])
    assert {q["ticker"]: (q["permaticker"], q["exchange"]) for q in identity} == {
        parent: (str(pid), "NASDAQ"), child: (str(cid), "NASDAQ")}
    columns = ["ticker", "date", "action", "contraticker", "value"]
    actions, action_ref = vendor_rows("actions", columns, [
        [("ticker", "in", [parent, child]), ("date", ">=", str(enter)), ("date", "<=", str(exit_))],
        [("ticker", "in", [parent, child]), ("date", ">", str(exit_)), ("action", "==", "split")],
    ])
    rights = {(row["ticker"], row["action"], row["contraticker"], row["date"]): row["value"]
              for row in actions if row["action"] not in AUXILIARY | {"split"}}
    assert len(rights) == 3
    assert D(rights[(parent, "spinoff", child, ex)]) == D(rights[(child, "spunofffrom", parent, ex)]) == VENDOR_RATIO
    assert D(rights[(parent, "spinoffdividend", child, ex)]) > 0
    splits = [(r["ticker"], r["date"], D(r["value"])) for r in actions if r["action"] == "split"]
    assert splits == ([] if scale == 1 else [(parent, "2024-12-13", 1 / scale)])

    endpoints = [(parent, enter), (parent, exit_), (child, exit_)]
    columns = ["permaticker", "ticker", "date", "open", "volume", "field_issue_mask", "zero_volume"]
    frozen = pool.group_table(quote_ref, [[("permaticker", "==", perm), ("date", "in", days)]
                                         for perm, days in [(pid, [enter, exit_]), (cid, [exit_])]], columns)
    assert len(frozen) == 3 and all(pool.open_status(q) == "POSITIVE_FROZEN_DAILY_OPEN" for q in frozen)
    frozen_by_key = {(row["ticker"], row["date"]): row for row in frozen}
    raw, stock_ref = vendor_rows("stocks", ["ticker", "date", "open", "volume", "close", "closeunadj", "lastupdated"], [
        [("ticker", "==", parent), ("date", "in", [str(enter), str(exit_)])],
        [("ticker", "==", child), ("date", "==", str(exit_))],
    ])
    assert len(raw) == 3
    licensed = {(row["ticker"], date.fromisoformat(row["date"])): row for row in raw}
    for key in endpoints:
        fresh, old = licensed[key], frozen_by_key[key]
        assert D(fresh["open"]) == D(str(old["open"])) > 0 and D(fresh["volume"]) == D(str(old["volume"])) > 0
        assert D(fresh["close"]) == D(fresh["closeunadj"]) * (scale if key[0] == parent else 1)
    if parent == "ZD":
        assert any(row["action"] == "tickerchangefrom" and row["contraticker"] == "JCOM" for row in actions)
        kibot = validate_kibot(parent, child, raw)
    else:
        kibot = []
    opening, closing, child_mark = (D(licensed[key]["open"]) for key in endpoints)
    assert opening == D(seat["entry_open"]) and closing == D(seat["exit_open"])
    budget, quantity = D(seat["starting_slot_usd"]), D(seat["modeled_quantity"])
    assert quantity == pool.entry_size(opening, budget)
    buy, sell, entitlement = [pool.cents(value) for value in (
        quantity * opening, quantity * closing, quantity * scale * VENDOR_RATIO * child_mark)]
    assert entitlement == pool.cents(quantity * scale / 3 * child_mark)
    fees = [pool.cents(value * pool.RATE) for value in (buy, sell, entitlement)]
    assert buy == D(seat["buy_notional"]) and fees[0] == D(seat["buy_fee"]) and sum(fees) == 0
    assert budget - buy - fees[0] == D(seat["residual_cash_after_buy"])
    gross = (budget - buy + sell + entitlement) / budget - 1
    return {"score_month": month, "security_id": seat["security_id"], "entitlement_security_id": f"SHARADAR:{cid}",
            "entry_at": seat["entry_at"], "exit_at": seat["exit_at"], "action_ex_exchange_session_date": ex,
            "original_slot_weight": seat["slot_weight_exact"], "original_slot_usd": str(budget),
            "normalized_parent_shares": str(quantity), "contemporaneous_parent_shares": str(quantity * scale),
            "child_virtual_shares": str(quantity * scale * VENDOR_RATIO), "vendor_ratio_literal": str(VENDOR_RATIO),
            "later_split_scale": str(scale), "buy_usd": str(buy), "parent_sell_usd": str(sell),
            "marked_child_leg_usd": str(entitlement), "fees_usd": [str(value) for value in fees],
            "gross_and_net_model_return_fraction": str(gross), "kibot_independent_open_checks": kibot,
            "actual_custody_and_fractional_cash_receipt": None, "historical_project_intake": None,
            "linked_action_rows": sorted(actions, key=lambda row: (row["date"], row["ticker"], row["action"])),
            "identity": identity, "open_quote_dates_and_scales": raw,
            "source_refs": [identity_ref, action_ref, stock_ref]}


def verification(out):
    original_pin = pin(ORIGINAL)
    assert original_pin["sha256"] == ORIGINAL_SHA
    source = read(ORIGINAL)
    assert pool.check_ref(source["license"]).is_file()
    before = pool.load_json(source["exact_same_pool_benchmark_input"])
    seats = pool.load_json(source["full_pool_refusal_and_seats"])
    added = {}
    for month, (_, number, *_) in CASES.items():
        seat, = (row for row in seats[month]["unresolved"] if row["security_id"] == f"SHARADAR:{number}")
        added[month] = replay_seat(month, seat, source["raw_05_quotes"])
    available = datetime.now(timezone.utc).isoformat()
    after = deepcopy(before)
    after.update(benchmark_id="window44-isolated-licensed-spinoff-research",
                 version="window44-spinoff-readback-v1",
                 source=before["source"] + "; two separately modeled vendor spinoff legs")
    for month, old, new in zip(SCOPE, before["periods"], after["periods"], strict=True):
        assert old["eligibility"] == new["eligibility"] and old["cost_fraction"] == new["cost_fraction"] is None
        assert set(old["member_gross_returns"]) == set(old["eligibility"]["members"])
        if month in added:
            overlay = added[month]
            member = overlay["security_id"]
            assert old["member_gross_returns"][member] is None
            new["member_gross_returns"][member] = overlay["gross_and_net_model_return_fraction"]
            new["available_at"] = available
    original_window, = [r for r in pool.load_json(source["original_matrix"]) if r["order"] == 44]
    market = pool.load_json(original_window["market_input"])["benchmark_04_input"]
    reports = {}
    for name, strategy in original_window["strategies"].items():
        files = strategy["files"]
        ledger = pool.load_json(files["04_input.json"])
        original_report = pool.load_json(files["04_report.json"])
        assert build_report(ledger, market) == original_report
        changed = build_report(ledger, market | {BENCH: after})
        original_check = build_report(ledger, market | {BENCH: before})
        assert changed["valuations"] == original_report["valuations"]
        assert changed["benchmarks"]["market"] == original_report["benchmarks"]["market"]
        assert changed["benchmarks"][BENCH]["reason"] == original_check["benchmarks"][BENCH]["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
        statuses = {}
        for index, month in enumerate(SCOPE):
            points = original_report["valuations"][index:index + 2]
            left, right = [benchmark_result(BENCH, packet | {"periods": [packet["periods"][index]]}, ledger, points)
                           for packet in (before, after)]
            assert left["reason"] == right["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
            removed = set(left["missing_members"]) - set(right["missing_members"])
            assert removed == ({added[month]["security_id"]} if month in added else set())
            assert set(right["missing_members"]) == set(left["missing_members"]) - removed
            statuses[month] = {"before": len(left["missing_members"]), "after": len(right["missing_members"]),
                               "removed": sorted(removed), "real_period_verdict": right}
        reports[name] = {"original_04": files["04_report.json"],
                         "candidate_04": save(out / f"{name}_04_READBACK.json", changed), "periods": statuses}
    receipts = {n: {"receipt": pin(ARCHIVE / f"evidence/{n}.json"),
                    "actual_archive_completed_at": read(ARCHIVE / f"evidence/{n}.json")["completed_at"]}
                for n in ("actions", "stocks", "tickers")}
    assert all(instant(item["actual_archive_completed_at"]) < instant(available) for item in receipts.values())
    return {"status": "TWO_REAL_SPINOFF_LEGS_ORIGINAL_04_REPLAYED_IN_ISOLATION", "observed_at": available,
            "original_replay": original_pin, "original_benchmark": source["exact_same_pool_benchmark_input"],
            "isolated_benchmark": save(out / "ISOLATED_BENCHMARK.json", after),
            "vendor_documents_actual_archive_receipts": receipts, "overlay": added, "native_04": reports,
            "official_unknown_count": source["unknown_pool_slots"], "official_returns_added": 0,
            "full_same_pool_return": None, "mark_scope": "retrospective_fractional_entitlement_economic_model_only",
            "network_requests": 0, "production_writes": 0}


if __name__ == "__main__":
    label, = sys.argv[1:]
    out = HERE / label
    assert out.parent == HERE and out.name.startswith("run-")
    out.mkdir()
    with localcontext(prec=28):
        print(json.dumps(save(out / "RESULT.json", verification(out)), ensure_ascii=False))
