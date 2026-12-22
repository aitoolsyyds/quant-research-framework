"""Extend the frozen three-holding-period 02 → 03 → 04 coverage in source order."""
from argparse import ArgumentParser
from collections import Counter
from contextlib import closing
import csv
from datetime import timezone, datetime
from decimal import Decimal
from fractions import Fraction
from hashlib import file_digest
import json
from pathlib import Path
import sqlite3
import sys


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
CONTROL = HERE.parents[2] / "V1.2中控联调"
W5 = LANES / "execution/wave5"
W6 = LANES / "execution/wave6"
WAVE2 = HERE.parent / "wave2"
WAVE3 = HERE.parent / "wave3"
sys.path[:0] = [str(W5), str(CONTROL)]
import find_overlap as source
from historical_03_to_04 import build_report, document, report_inputs, verify_rejections
from historical_market_benchmark import SOURCE, read_table as read_market
from historical_portfolio import events_for, hash_body, load_book, persist
from verify_overlap import ensure_rankings, read_native


FACTORS = ("Mom12m", "AssetGrowth")
BRPA = "SHARADAR:121393"
BRPA_POLICY = "V1.2_BRPA_PUBLIC_COMMON_DO_NOT_TENDER_SELL_AT_NEXT_OPEN_V1"
R = Fraction
ANCHOR_2018 = ("201802", "201803", "201804")
ANCHOR_2021 = ("202104", "202105", "202106")
PINS = {
    "coverage": (W5 / "coverage/coverage.json", "8d712b4abe947c0e7bdbedd499c7820e3e37227eabfa3836096bb5089d691df7"),
    "scan_plan": (W5 / "scan_plan.json", "2f6d18a8818366c06198deadd362520ac591bd0941be0ebc8dee40aed83ff35e"),
    "scan_receipt": (W5 / "target_scan/scan_receipt.json", "bc1490b8b633f5a488f67c33edc7d108131957e112ada0758e1aaf90c24643eb"),
    "anchor_2018_receipt": (CONTROL / "2018_真实反向订单净额验收.json",
                           "2ab9b99a1e2bd08a0eca0a9f81f6e0dbba442653dc29746e0a8b72f57c00200b"),
    "anchor_2018_reports": (W5 / "moderator_replay/native_04_reports.json",
                            "4e6cce38a7c64e738f8c61937d3904f8fe77555c82e09fd6f44de58e00eb942a"),
    "anchor_2021_Mom12m": (CONTROL / "historical_03_04_run_002/04_report.json",
                          "1384fe3a2e0ddd40f7e53ba586b7817598c03b514333739a17734e548a26d1e3"),
    "anchor_2021_AssetGrowth": (WAVE3 / "run_002/04_report.json",
                               "639280c7b187635a1926513130bc529d4dd27c6c9b0888e8e0c0ed2ac2042374"),
    "overlay": (WAVE2 / "run_001/label_overlay.json", "8f9801e352a0a97ebe1a2013ee28dd989fb577cf9592b3047f1afca894325ad6"),
    "anchor_2021_overlay_receipt": (WAVE3 / "RESULT.json", "33aa832c46a48801fedca4693d4c86c520faf9adfce3e569bbe6b3af5cae2f16"),
    "strict_same_pool_reference": (CONTROL / "historical_same_pool_bound.json",
                                   "6df2cf9349eae30c38ec9a8b3faf6fd0cd07b0546154ff502bab9439e157263b"),
}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def bind(path, digest=None):
    with path.open("rb") as stream:
        sha = file_digest(stream, "sha256").hexdigest()
    require(digest in (None, sha), f"BOUND_ARTIFACT_CHANGED:{path}")
    return {"path": str(path), "sha256": sha, "bytes": path.stat().st_size}


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, allow_nan=False, indent=2) + "\n", encoding="utf-8")


def cents(amount):
    return R((amount * 100 + R(1, 2)) // 1, 100)


def percent_matches(observed, value):
    return abs(R(observed) - 100 * value) <= R(1, 200000000)


def amount_text(value):
    return f"{Decimal(value.numerator) / Decimal(value.denominator):.2f}"


def native_audit(path, book, report, packet=None):
    records = read_native(path, book["run_id"])
    require(records == book["events"], "ORIGINAL_SQLITE_EVENT_READBACK_MISMATCH")
    cash, fees, distributions, traded = R(book["config"]["starting_cash"]), R(0), R(0), R(0)
    require(cash == 1000 and book["config"]["fee_bps"] == 10 and report["source_ledger_sha256"] == document(book)[1],
            "MODELED_CASH_FEE_OR_REPORT_SOURCE_CHANGED")
    held, count, nav_by_seq, distributions_nonzero = {}, 0, {}, 0
    kind_order = ["initial_cash", "rebalance", "settle", "rebalance", "settle", "rebalance", "settle", "liquidate"]
    require([event["kind"] for event in records] == kind_order, "ORIGINAL_EVENT_SEQUENCE_MISMATCH")
    for event, kind in zip(records, kind_order, strict=True):
        seq = event["event_upper_seq"]
        if kind in ("rebalance", "liquidate"):
            if kind == "rebalance" and packet:
                period = packet["periods"][(seq - 1) // 2]
                t = period["target"]["target"]
                require(source.utc(t["decision_at"]) < source.utc(event["as_of"])
                        == source.utc(t["earliest_execution_at"]) == source.utc(period["open_at"])
                        and event["target_id"] == period["target"]["target_id"]
                        and event["price_grid"] == period["open_prices"], "UNBOUND_OR_FUTURE_TARGET")
            names = []
            for fill in event["fills"]:
                name = fill["security_id"]
                require(name not in names and fill["side"] in ("buy", "sell"), "DUPLICATE_OR_INVALID_TRADE")
                names.append(name)
                qty, amount, fee = (R(fill[k]) for k in ("quantity", "notional", "fee"))
                require(qty > 0 and qty * 10**6 % 1 == 0
                        and amount == cents(qty * R(event["price_grid"][name]))
                        and fee == cents(amount / 1000), "TRADE_AMOUNT_FEE_OR_UNIT_MISMATCH")
                side = 1 if fill["side"] == "buy" else -1
                units = held.get(name, R(0)) + side * qty
                cash -= side * amount + fee
                fees += fee
                traded += amount
                count += 1
                require(units >= 0 and cash >= 0, "RISK_CASH_OR_HOLDING_UNDERFLOW")
                if units:
                    held[name] = units
                else:
                    held.pop(name, None)
        if kind == "settle":
            payments = {name: R(value) for name, value in event["cash_distributions"].items()}
            require(payments.keys() == held.keys() and all(x >= 0 for x in payments.values()),
                    "DISTRIBUTION_GRID_MISMATCH")
            if packet:
                period = packet["periods"][seq // 2 - 1]
                require(event["as_of"] == period["close_at"]
                        and payments == {name: cents(qty * R(period["cash_per_unit"][name]))
                                         for name, qty in held.items()}
                        and event["target_id"] == period["target"]["target_id"], "DISTRIBUTION_OR_SETTLE_MISMATCH")
            distributions_nonzero += sum(value != 0 for value in payments.values())
            distributions += sum(payments.values())
            cash += sum(payments.values())
        nav = cash + sum(qty * R(event["marks"][name]) for name, qty in held.items())
        require({name: R(qty) for name, qty in event["positions"].items()} == held
                and (R(event["cash"]), R(event["fees_to_date"]), R(event["nav_exact"])) == (cash, fees, nav),
                "REBUILT_CASH_OR_NAV_MISMATCH")
        nav_by_seq[seq] = nav
    require(not held and len(report["valuations"]) == 4 and len(records) == 8
            and tuple(row["event_upper_seq"] for row in report["valuations"]) == (0, 2, 4, 7)
            and R(report["closing_nav"]) == R(report["valuations"][-1]["nav"]) == cash
            and R(report["fees"]) == fees and percent_matches(report["net_return_pct"], cash / 1000 - 1),
            "FINAL_CLOSE_OR_REPORT_MISMATCH")
    for row in report["valuations"]:
        seq = row["event_upper_seq"]
        require(R(row["nav"]) == cents(nav_by_seq[seq]) and R(row["cash"]) == R(records[seq]["cash"])
                and source.utc(row["at"]) == source.utc(records[seq]["as_of"]), "VALUATION_GRID_OR_VALUE_MISMATCH")
    require(all(source.utc(a["as_of"]) <= source.utc(b["as_of"]) for a, b in zip(records, records[1:])),
            "BACKDATED_LEDGER_EVENT")
    return {"closing_nav": report["closing_nav"], "closing_cash": records[-1]["cash"],
            "net_return_pct": report["net_return_pct"], "fees": report["fees"], "fills": count,
            "gross_traded_usd": amount_text(traded), "economic_distribution_usd": amount_text(distributions),
            "nonzero_distributions": distributions_nonzero, "event_count": len(records),
            "valuation_count": len(report["valuations"]), "run_id": book["run_id"], "report_id": report["report_id"]}


def scan_inputs():
    inputs = {key: bind(path, sha) for key, (path, sha) in PINS.items()}
    coverage, plan = read(PINS["coverage"][0]), read(PINS["scan_plan"][0])
    require(coverage["scan_scope"] == plan and tuple(plan["factors"]) == FACTORS
            and len(coverage["windows"]) == 46 and plan["months_per_window"] == 3
            and plan["initial_usd_per_strategy"] == "1000.00" and plan["one_way_fee_bps"] == 10,
            "COVERAGE_CONTRACT_CHANGED")
    scan = W5 / "target_scan"
    targets = source.files(scan)
    inputs["target_scan"] = bind(scan / "targets.json", coverage["targets_sha256"])
    ranking = ensure_rankings(scan)
    require(ranking == (96, 208463), "UNEXPECTED_FROZEN_RANK_COVERAGE")
    contract, refs, sessions, _, _ = source.selection.load_source()
    quote_ref = contract["inputs"]["quotes"]
    require(quote_ref == coverage["quote_ref"], "FROZEN_QUOTE_REFERENCE_CHANGED")
    for key in ("scores", "eligibility", "quotes"):
        inputs[key] = contract["inputs"][key]
    inputs["calendar"] = refs["calendar"]
    inputs["contract"] = bind(source.selection.CONTRACT, source.selection.CONTRACT_SHA)
    season = {}
    for _, opening, _ in sessions:
        season.setdefault(opening.strftime("%Y%m"), opening)
    ordered = sorted(season.values())
    labels, label_refs, opens = {}, {}, {}
    manifest = source.REPORT / "source_manifest.json"
    inputs["frozen_label_manifest"] = bind(manifest, coverage["label_manifest_sha256"])
    label_sources = {x["path"]: x for x in read(manifest)["C_consumed_outputs"]}
    months = sorted({month for _, month in targets})
    require(len(months) == 48 and [row["score_months"] for row in coverage["windows"]]
            == [months[i:i+3] for i in range(46)], "SOURCE_WINDOW_ORDER_CHANGED")
    for month in months:
        these = [targets[name, month] for name in FACTORS]
        start = these[0]["target"]["earliest_execution_at"]
        require(all(t["target"]["earliest_execution_at"] == start for t in these), "FACTOR_OPEN_MISMATCH")
        end = ordered[ordered.index(source.utc(start)) + 1].isoformat()
        opens[month] = start, end
        labels[month], label_refs[month] = source.labels_for(
            month, label_sources, set.union(*(source.positions(t) for t in these)))
    grid = source.quote_grid(targets, labels, quote_ref)
    require(len(grid) == coverage["quote_records_filtered"], "FROZEN_QUOTE_GRID_SIZE_CHANGED")
    return inputs, coverage, targets, labels, label_refs, opens, grid, quote_ref, ranking


def reuse_overlay(targets, labels, label_refs, opens, grid, quote_ref):
    record = read(PINS["overlay"][0])
    label = labels["202104"][BRPA]
    start, end = opens["202104"]
    t = targets["AssetGrowth", "202104"]["target"]
    require(record["status"] == "VALID_UNDER_EXPLICIT_RESEARCH_POLICY"
            and record["policy_id"] == BRPA_POLICY and record["security_id"] == BRPA
            and record["horizon_id"] == "1m" and record["period_id"] == "202104"
            and (record["entry_at"], record["exit_at"]) == (start, end)
            and source.utc(record["signal_available_at"]) == source.utc(t["decision_at"])
            and record["sources"]["original_label"] == label_refs["202104"]
            and record["sources"]["quotes"] == quote_ref and record["original_label_state"] == "action_unresolved"
            and label["label_status"] == "action_unresolved" and not label["forward_return"]
            and record["policy"]["cash_conversion_election"] == "DO_NOT_ELECT_OR_TENDER_BEFORE_OR_AFTER_SALE"
            and record["policy"]["cash_distribution_usd_per_snapshot_share"] == "0"
            and record["adjusted_share_qty_multiplier"] == "1", "BRPA_OVERLAY_OUTSIDE_EXISTING_RESEARCH_POLICY")
    entry, exit_price = (source.checked_price(grid, BRPA, clock) for clock in (start, end))
    require([R(item["split_adjusted_open"]) for item in record["endpoints"]] == [R(entry), R(exit_price)]
            and abs(R(record["forward_return"]) - (R(exit_price) / R(entry) - 1)) < R(1, 10**23),
            "BRPA_OVERLAY_FIXED_OPEN_MISMATCH")
    require(BRPA in source.positions(targets["AssetGrowth", "202104"])
            and BRPA not in source.positions(targets["AssetGrowth", "202105"]), "BRPA_NEXT_OPEN_SALE_POLICY_MISMATCH")
    attached = {**labels, "202104": {**labels["202104"], BRPA: {
        **label, "label_status": "valid", "entry_at": start, "exit_at": end, "forward_return": record["forward_return"],
    }}}
    return attached


def make_cases(coverage, targets, labels, refs, opens, grid, quote_ref, overlay):
    scenarios, fresh_states = {}, []
    for existing in coverage["windows"]:
        months = tuple(existing["score_months"])
        first, end = opens[months[0]][0], opens[months[-1]][1]
        require((first, end) == (existing["from"], existing["to"]), "FROZEN_WINDOW_CLOCK_CHANGED")
        if existing["state"] in ("EXCLUDED_BASELINE_ALREADY_REPLAYED", "EXECUTION_OUTSIDE_VALIDATION_CALENDAR"):
            fresh_states.append((existing, {}))
            continue
        normal, failures = {}, {}
        for name in FACTORS:
            try:
                packet = source.make_packet(name, months, targets, labels, refs, quote_ref, grid,
                                            coverage["scan_scope"], opens)
                events_for(packet)
                normal[name] = packet
            except (ValueError, KeyError, ArithmeticError) as error:
                failures[name] = str(error)
        require(failures == existing.get("reasons", {}) and len(normal) == 2 - len(failures),
                f"FROZEN_COVERAGE_RERUN_DIFFERS:{months}:{failures}")
        fresh_states.append((existing, failures))
        if months == ANCHOR_2018:
            continue
        if not failures:
            scenarios[months] = "FROZEN_COMPLETE", normal
        if failures == {"AssetGrowth": f"LABEL_STATUS:action_unresolved:{BRPA}"} and "202104" in months:
            packet = source.make_packet("AssetGrowth", months, targets, overlay, refs, quote_ref, grid,
                                        coverage["scan_scope"], opens)
            packet["label_bindings"]["supplement"] = {
                **bind(*PINS["overlay"]), "research_policy": BRPA_POLICY, "scope": ["202104", BRPA, "1m"],
                "official_frozen_label_admitted": False,
            }
            packet["research_report_sha256"] = hash_body(packet["label_bindings"])
            for row in packet["periods"]:
                row["close_ref"] = hash_body([quote_ref["sha256"], row["close_at"], row["close_prices"],
                                               packet["research_report_sha256"]])
            sales = [f for event in events_for(packet) if source.utc(event["as_of"]) == source.utc(opens["202104"][1])
                     for f in event.get("fills", []) if f["security_id"] == BRPA]
            require(len(sales) == 1 and sales[0]["side"] == "sell", "BRPA_RESEARCH_MODEL_DID_NOT_SELL_AT_NEXT_OPEN")
            scenarios[months] = "BRPA_CONDITIONAL_RESEARCH", dict(normal, AssetGrowth=packet)
    return scenarios, fresh_states


def market_sources(grids, calendar):
    license_file = SOURCE / "DATA_HANDOFF.md"
    license_text = license_file.read_text()
    require("用户已购买 Full History Bundle" in license_text and "研究对话" in license_text,
            "SPY_SOURCE_LICENSE_NOT_BOUND")
    days = sorted({stamp[:10] for grid in grids for stamp in grid})
    identity, identity_ref = read_market("tickers", [("ticker", "==", "SPY")],
                                        ["ticker", "permaticker", "table", "category"])
    require(len(identity) == 1 and [identity[0][k] for k in ("permaticker", "table", "category")]
            == ["118691", "funds", "ETF"], "SPY_HISTORICAL_IDENTITY_MISMATCH")
    quotes, quote_ref = read_market("funds", [("ticker", "==", "SPY"), ("date", "in", days)],
                                    ["ticker", "date", "open", "volume"])
    actions, action_ref = read_market("actions", [("ticker", "==", "SPY"), ("date", ">=", days[0]),
                                                   ("date", "<=", days[-1])], ["ticker", "date", "action", "value"])
    by_day = {row["date"]: row for row in quotes}
    require(len(by_day) == len(quotes), "SPY_DUPLICATE_DAILY_OPEN")
    return by_day, actions, {"identity_source": identity_ref, "quote_source": quote_ref, "action_source": action_ref,
                             "identity": identity[0], "license": bind(license_file), "calendar_source": calendar}


def market_grid(clock, available_at, market_cache):
    quote_rows, actions, refs = market_cache
    days = [stamp[:10] for stamp in clock]
    require(len(days) == 4 and sorted(set(days)) == days, "SPY_INVALID_CHECKPOINT_GRID")
    require(all(day in quote_rows and Decimal(quote_rows[day]["open"]) > 0
                and Decimal(quote_rows[day]["volume"]) > 0 for day in days), "SPY_UNPROVED_BOUNDARY_OPEN")
    actions = sorted((row for row in actions if days[0] <= row["date"] <= days[-1]), key=lambda row: row["date"])
    require(all(row["action"] == "dividend" and row["date"] not in days and Decimal(row["value"]).is_finite()
                and Decimal(row["value"]) >= 0 for row in actions), "SPY_UNSUPPORTED_DISTRIBUTION_OR_BOUNDARY")
    evidence = dict(refs, opens=[quote_rows[d] for d in days], dividends=actions, fee_bps_each_side=10)
    rate = Decimal(".001")
    accrued = Decimal(0)
    prices = {day: Decimal(quote_rows[day]["open"]) for day in days}
    periods = []
    for i, (start, end) in enumerate(zip(days, days[1:])):
        nav_open = prices[start] + accrued
        accrued += sum(Decimal(row["value"]) for row in actions if start < row["date"] < end)
        gross = (prices[end] + accrued) / nav_open - 1
        cost = (1 + gross) - (1 + gross) / (1 + rate) if i == 0 else (
            prices[end] * rate / nav_open if i == 2 else Decimal(0))
        periods.append({"start_at": clock[i], "end_at": clock[i + 1], "available_at": available_at,
                        "gross_return": str(gross), "cost_fraction": str(cost)})
    direct = (R(prices[days[-1]]) * R(999, 1000) + sum(R(row["value"]) for row in actions)) / (
        R(prices[days[0]]) * R(1001, 1000)) - 1
    return ({"market": {"kind": "market", "scope": "historical_research_only", "currency": "USD",
                         "return_basis": "net_total_return", "valuation_basis": "split_normalized_session_open",
                         "benchmark_id": "SPY_historical_research_buy_hold",
                         "cost_policy": "10_bps_buy_and_sell", "source": "pinned local Sharadar funds/actions",
                         "license_ref": refs["license"]["path"], "version": document(evidence)[1],
                         "periods": periods}}, evidence, direct)


def strategy_run(dir_path, name, packet, stamp, baseline, expected_market):
    dir_path.mkdir(exist_ok=True)
    db = dir_path / "ledger.sqlite3"
    expected = hash_body(packet)
    previous = bind(db)["sha256"] if db.exists() else None
    if previous:
        with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
            require(conn.execute("SELECT run_id FROM portfolio_runs").fetchall() == [(expected,)],
                    "EXISTING_WINDOW_POINTS_TO_OTHER_RUN")
    book = persist(db, packet)
    require(book["run_id"] == expected and load_book(db, expected) == book, "03_REOPEN_MISMATCH")
    after = bind(db)
    require(persist(db, packet) == book and after == bind(db) and previous in (None, after["sha256"]),
            "03_IDEMPOTENCY_MISMATCH")
    ledger = report_inputs(book, stamp)
    report = build_report(ledger, baseline)
    audit = native_audit(db, book, report, packet)
    market_result = report["benchmarks"]["market"]
    if expected_market is not None:
        require(market_result["status"] == "comparable"
                and percent_matches(market_result["cumulative_net_return_pct"], expected_market)
                and percent_matches(market_result["active_return_percentage_points"],
                                    R(report["net_return_pct"]) / 100 - expected_market), "04_SPY_RECONCILIATION_MISMATCH")
    require(report["benchmarks"]["eligible_universe_equal_weight"]["status"] == "missing",
            "FORMAL_SAME_POOL_NOT_AVAILABLE")
    for filename, obj in (("03_packet.json", packet), ("03_book.json", book), ("04_input.json", ledger),
                          ("04_report.json", report)):
        path = dir_path / filename
        if path.exists():
            require(read(path) == obj, f"EXISTING_WINDOW_EXPORT_CHANGED:{path}")
        else:
            write(path, obj)
    return dict(audit, factor=name, market_status=market_result["status"],
                market_net_return_pct=market_result.get("cumulative_net_return_pct"),
                active_return_pp=market_result.get("active_return_percentage_points"),
                same_pool_status="missing", reopened_and_duplicate_bytes_identical=True,
                files={p.name: bind(p) for p in sorted(dir_path.iterdir()) if p.is_file()})


def anchors():
    common_18 = W5 / "moderator_replay"
    sources = {
        ANCHOR_2018: {factor: (common_18 / f"{factor}.sqlite3", read(PINS["anchor_2018_reports"][0])[factor])
                      for factor in FACTORS},
        ANCHOR_2021: {
            "Mom12m": (CONTROL / "historical_03_04_run_002/ledger.sqlite3", read(PINS["anchor_2021_Mom12m"][0])),
            "AssetGrowth": (WAVE3 / "run_002/ledger.sqlite3", read(PINS["anchor_2021_AssetGrowth"][0])),
        },
    }
    published_2018 = W6 / "published/published_04_report.json"
    published = read(published_2018)
    require(published["benchmarks"]["market"]["status"] == "comparable", "PRIOR_2018_SPY_NOT_BOUND")
    result = {}
    for months, group in sources.items():
        reads = {}
        for name, (db, report) in group.items():
            with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
                run_id, = conn.execute("SELECT run_id FROM portfolio_runs").fetchall()
            book = load_book(db, run_id[0])
            result_row = native_audit(db, book, report)
            result_row["ledger_read_only"] = bind(db)
            result_row["market_status"] = "comparable"
            result_row["market_net_return_pct"] = (published if months == ANCHOR_2018 else report)[
                "benchmarks"]["market"]["cumulative_net_return_pct"]
            reads[name] = result_row
        result[months] = reads
    return result, bind(published_2018)


def result_table(base, matrix):
    fields = ("order", "score_months", "from", "to", "source_state", "state", "research_policy", "same_pool_status",
              "previous_both_strategies_checked", "current_pair_checked", "Mom12m_terminal_usd",
              "Mom12m_cost_usd", "Mom12m_fills", "Mom12m_net_pct", "AssetGrowth_terminal_usd",
              "AssetGrowth_cost_usd", "AssetGrowth_fills", "AssetGrowth_net_pct", "SPY_net_pct",
              "overlapping_window_orders", "frozen_refusal_reasons", "error")
    with (base / "window_matrix.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for item in matrix:
            row = {name: item.get(name) for name in fields}
            row["score_months"] = "/".join(item["score_months"])
            row["overlapping_window_orders"] = ",".join(str(x) for x in item["overlapping_window_orders"])
            row["frozen_refusal_reasons"] = json.dumps(item["frozen_refusal_reasons"], ensure_ascii=False)
            for factor in FACTORS:
                strategy = item.get("strategies", {}).get(factor, {})
                for column, key in (("terminal_usd", "closing_nav"), ("cost_usd", "fees"),
                                    ("fills", "fills"), ("net_pct", "net_return_pct")):
                    row[factor + "_" + column] = strategy.get(key)
                row["SPY_net_pct"] = strategy.get("market_net_return_pct")
            writer.writerow(row)


def run(base):
    inputs, coverage, targets, labels, refs, opens, grid, quote_ref, ranking = scan_inputs()
    engine_inputs = {
        name: bind(Path(sys.modules[name].__file__))
        for name in ("selection", "find_overlap", "historical_portfolio", "historical_03_to_04",
                     "historical_market_benchmark", "performance", "verify_overlap")
    }
    cases, rerun = make_cases(coverage, targets, labels, refs, opens, grid, quote_ref,
                              reuse_overlay(targets, labels, refs, opens, grid, quote_ref))
    prior, inputs["anchor_2018_published_report"] = anchors()
    require(len(cases) == 14 and sum(value[0] == "FROZEN_COMPLETE" for value in cases.values()) == 12,
            "UNEXPECTED_EXECUTABLE_WINDOW_SET")
    markets = market_sources([[opens[m[0]][0], *(opens[month][1] for month in m)] for m in cases], inputs["calendar"])
    base.mkdir(exist_ok=True)
    stamp_path = base / "first_recorded_run_at.json"
    if not stamp_path.exists():
        write(stamp_path, {"available_at": datetime.now(timezone.utc).isoformat()})
    stamp = read(stamp_path)["available_at"]
    require(source.utc(stamp) >= max(source.utc(entry["to"]) for entry, _ in rerun), "REPORT_TIME_BACKDATED")
    results = []
    first_rejection = None
    for index, (entry, failures) in enumerate(rerun, 1):
        months = tuple(entry["score_months"])
        limits = {"same_pool_status": "missing", "previous_both_strategies_checked": False,
                  "current_pair_checked": False}
        row = {"order": index, "score_months": list(months), "from": entry["from"], "to": entry["to"],
               "source_state": entry["state"], "state": entry["state"], "frozen_refusal_reasons": failures,
               **limits}
        results.append(row)
        if months in prior:
            row.update(state="PREVIOUSLY_CHECKED_READ_ONLY", strategies=prior[months],
                       research_policy=BRPA_POLICY if months == ANCHOR_2021 else "frozen_labels_only",
                       previous_both_strategies_checked=True)
            require(all(tuple(x["at"][:10] for x in (
                read(PINS["anchor_2018_reports"][0])[f]["valuations"] if months == ANCHOR_2018
                else read(PINS["anchor_2021_" + f][0])["valuations"]))
                == (entry["from"][:10], *(opens[m][1][:10] for m in months)) for f in FACTORS),
                    "PREVIOUS_COVERAGE_DOES_NOT_MATCH_WINDOW")
        if months not in cases:
            continue
        kind, packets = cases[months]
        row["research_policy"] = BRPA_POLICY if kind == "BRPA_CONDITIONAL_RESEARCH" else "frozen_labels_only"
        window = base / "-".join(months)
        window.mkdir(exist_ok=True)
        try:
            clock = [opens[months[0]][0], *(opens[m][1] for m in months)]
            baseline, evidence, rational = {}, None, None
            try:
                baseline, evidence, rational = market_grid(clock, stamp, markets)
            except (ValueError, ArithmeticError, KeyError) as error:
                row["market_issue"] = str(error)
            proof = {"evidence": evidence, "benchmark_04_input": baseline, "status": "bound" if evidence else "missing"}
            proof_path = window / "market_benchmark.json"
            if proof_path.exists():
                require(read(proof_path) == proof, "EXISTING_MARKET_BENCHMARK_CHANGED")
            else:
                write(proof_path, proof)
            row["market_input"] = bind(proof_path)
            results_by_factor = {}
            errors = {}
            for factor in FACTORS:
                try:
                    results_by_factor[factor] = strategy_run(window / factor, factor, packets[factor],
                                                             stamp, baseline, rational)
                except (ValueError, OSError, KeyError, sqlite3.Error, ArithmeticError) as error:
                    errors[factor] = str(error)
            row["strategies"] = results_by_factor
            if errors:
                row.update(state="NATIVE_REPLAY_OR_AUDIT_FAILED", error=errors)
                continue
            row.update(state="VERIFIED_" + kind, current_pair_checked=True)
            if first_rejection is None and kind == "FROZEN_COMPLETE":
                reject_dir = base / "rejected_probes"
                reject_dir.mkdir(exist_ok=True)
                rejection = verify_rejections(reject_dir, packets["Mom12m"])
                require(rejection == ["HISTORICAL_TARGET_CLOCK_MISMATCH", "HISTORICAL_OPEN_PROVENANCE_MISMATCH"],
                        "WRONG_NEGATIVE_TEST_OUTCOMES")
                first_rejection = {"score_months": months, "reasons": rejection,
                                   "aborted_without_writes": True, "database": bind(reject_dir / "rejected.sqlite3")}
            print(index, "/".join(months), row["state"], flush=True)
        except (ValueError, OSError, KeyError, sqlite3.Error, ArithmeticError) as error:
            row.update(state="NATIVE_REPLAY_OR_AUDIT_FAILED", current_pair_checked=False, error=str(error))
            print(index, "/".join(months), row["state"], str(error), flush=True)
    for item in results:
        item["overlapping_window_orders"] = [
            other["order"] for other in results if item is not other and
            source.utc(item["from"]) < source.utc(other["to"]) and source.utc(other["from"]) < source.utc(item["to"])
        ]
    result_table(base, results)
    require(all(item == bind(Path(item["path"])) for item in engine_inputs.values()),
            "CANONICAL_ENGINE_CHANGED_DURING_REPLAY")
    summary = dict(state_counts=dict(Counter(r["state"] for r in results)), original_states=coverage["by_state"],
                   total_windows=len(results), root_ranking_batches_verified=ranking[0], root_score_rows=ranking[1],
                   new_strategy_runs=sum(2 for r in results if r["current_pair_checked"]),
                   new_verified_fills=sum(v["fills"] for r in results if r["current_pair_checked"] for v in r["strategies"].values()),
                   first_original_03_negative_tests=first_rejection, inputs=inputs,
                   market_source_bindings=markets[2], frozen_label_refs=refs, engine_inputs=engine_inputs,
                   frozen_labels_rewritten=False, formal_same_pool_windows_added=0,
                   current_independent_work_only=True, overlapping_windows_meaning="shared holding dates; no aggregation or inference")
    write(base / "window_matrix.json", results)
    write(base / "execution_receipt.json", summary)
    return summary


if __name__ == "__main__":
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("--output", type=Path, default=HERE / "run")
    args = cli.parse_args()
    dest = args.output.resolve()
    require(dest.parent == HERE, "OUTPUT_NOT_WITHIN_WAVE20")
    output = run(dest)
    print(json.dumps({key: output[key] for key in ("state_counts", "total_windows", "new_strategy_runs",
                                                   "new_verified_fills")}, ensure_ascii=False))
    if output["state_counts"].get("NATIVE_REPLAY_OR_AUDIT_FAILED"):
        raise SystemExit(2)
