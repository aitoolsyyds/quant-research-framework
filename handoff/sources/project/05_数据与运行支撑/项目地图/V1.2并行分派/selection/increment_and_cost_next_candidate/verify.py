"""Read the same frozen scores and model three portfolios on fixed historical windows."""
from datetime import datetime, timezone
from decimal import Decimal as D
from fractions import Fraction as F
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO
import json
from pathlib import Path
import re
import sqlite3
import sys

import pandas as pd

HERE = Path(__file__).resolve().parent
SELECT = HERE.parent
LANES = SELECT.parent
CONTROL = LANES.parent / "V1.2中控联调"
sys.path[:0] = [str(SELECT / "wave20"), str(SELECT / "wave21"), str(CONTROL)]
import replay_windows as native
import same_pool as pool

sel = native.source.selection
FACTORS = ("Mom12m", "AssetGrowth")
BLEND = "blend:Mom12m+AssetGrowth"
MONTHS = ("202012", "202101", "202102", "202105")
WINDOWS = {"original_wave21": MONTHS[:3], "original_202105": MONTHS[3:]}
CENSUS = SELECT / "wave21/coverage_census.json"
INCREMENTS = CONTROL / "factor_increment_independent_readback.json"
COMP = SELECT / "wave21/comparison.json"
LABEL_MONTHS = SELECT / "wave14/review.json"
NATIVE_REPLAY = LANES.parents[2] / "03_风控与交易执行/V1.2自有模拟/historical_portfolio.py"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def write(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
    return native.bind(path)


def original_stats():
    path = CONTROL / "recheck_factor_increments.py"
    spec = spec_from_file_location("original_increment", path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def selected_targets(contract, references, sessions, batches, schedule, memberships, labels):
    rules = contract["rules"]
    spec_path = original_stats().ROOT / ".agents/skills/claude-quant/templates/factor_research.py"
    spec = spec_from_file_location("skill_factor_research", spec_path)
    skill = module_from_spec(spec)
    spec.loader.exec_module(skill)
    metrics = original_stats()
    readback = {row["month"]: row for row in sel.read_json(INCREMENTS)["monthly_increments"]}
    frame = pd.read_parquet(BytesIO(sel.checked_bytes(contract["inputs"]["scores"])),
                           filters=[("period_id", "in", list(MONTHS))])
    result, stats = {}, {}
    policy = sel.read_json(sel.POLICY)
    dates = {stamp[1]: stamp for stamp in sessions}
    for month in MONTHS:
        stamp = schedule[(FACTORS[0], month)]
        require(stamp == schedule[(FACTORS[1], month)] == references[month][1], "TWO_REAL_SCORE_CLOCKS_DRIFTED")
        both = {}
        for factor in FACTORS:
            ref = batches[factor, month]["metadata"]
            meta = json.loads(sel.checked_bytes(ref))
            data = sel.checked_bytes(meta["files"]["scores.csv"])
            accepted = sel.receive_scores(batches[factor, month], meta, data, set(memberships[month]), stamp)
            both[factor] = (ref, accepted)
        frozen = frame[frame["period_id"].eq(month)].pivot(index="security_id", columns="factor_id", values="score")
        for factor in FACTORS:
            accepted = both[factor][1]
            finite = frozen[factor].dropna()
            require(set(finite.index) == set(accepted) and all(abs(float(accepted[key])-float(value)) < 1e-15
                    for key, value in finite.items()), "FROZEN_PARQUET_AND_02_RECEIPT_MISMATCH")
        common = frozen.dropna().copy()
        common[BLEND] = (common[FACTORS[0]] + common[FACTORS[1]]) / 2
        returns = pd.Series({key: float(row["forward_return"]) if row["label_status"] == "valid" else None
                             for key, row in labels[month].items()})
        observed = {factor: metrics.measure(common[factor], returns, rules, skill) for factor in (*FACTORS, BLEND)}
        check = readback[month]
        require(observed[BLEND]["n"] == check["common_scored"]
                and observed[BLEND]["n_paired"] == check["common_labeled"], "ORIGINAL_COMMON_COHORT_DRIFT")
        for factor in FACTORS:
            for metric in ("rank_ic", "gross_spread"):
                left, right = observed[BLEND][metric], observed[factor][metric]
                metrics.close(left-right if left is not None and right is not None else None,
                              check[f"blend_minus_{factor}_{metric}"])
        common_ids = sorted(common.index)
        constraint = {factor: {key: both[factor][1][key] for key in common_ids} for factor in FACTORS}
        constraint[BLEND] = {key: (constraint[FACTORS[0]][key] + constraint[FACTORS[1]][key]) / 2 for key in common_ids}
        for factor, ranking in constraint.items():
            body = {"purpose": "DIAGNOSTIC_COMMON_SCORE_COMPARISON_ONLY", "period_id": month, "variant": factor,
                    "original_score_receipts": {f: both[f][0] for f in FACTORS},
                    "common_ids_sha256": sel.body_sha(common_ids),
                    "fixed_blend_weights": {"Mom12m": "0.5", "AssetGrowth": "0.5"}}
            meta = {"batch_id": sel.body_sha(body), "period_id": month, "factor_id": factor,
                    "definition_version": "ISOLATED_COMMON_COHORT_RESEARCH",
                    "signal_available_at": stamp.isoformat()}
            item = sel.build_target(meta, ranking, dates[references[month][2]],
                                    policy | {"policy_id": "candidate_common_score_cost_no_adoption"}, body)
            chosen = [row["security_id"] for row in item["target"]["positions"]]
            archive_choice = sorted(common_ids, key=lambda key: (-common.at[key, factor], key))[:10]
            require(chosen == archive_choice, "DECIMAL_AND_ARCHIVE_FLOAT_DISAGREE_AT_SELECTION_BOUNDARY")
            result[factor, month] = item
        stats[month] = {"frozen_common_scores": len(common), "comparison": observed,
                        "original_increment_reproduced": check}
    return result, stats, native.bind(spec_path)


def pool_packet(months, expected, seats, stamp, archive, refs):
    kind = "eligible_universe_equal_weight"
    periods = []
    for month in months:
        time = expected[month]
        income = {}
        costs = F(0)
        for row in seats[month]:
            if row["outcome"] == "UNKNOWN_SLOT":
                income[row["security_id"]] = None
                continue
            cost = F(row["buy_fee"]) + F(row["sell_fee"])
            costs += cost
            denominator = F(1000, row["parent_denominator"])
            gross = F(row["modeled_return"]) + cost / denominator
            income[row["security_id"]] = str(D(gross.numerator)/D(gross.denominator))
        members = sorted(income)
        periods.append({"start_at": time[2].isoformat(), "end_at": time[3].isoformat(), "available_at": stamp,
                        "eligibility": {"snapshot_id": sel.body_sha([refs["eligibility"]["sha256"], month]),
                                        "complete": True, "members": members, "as_of": time[1].isoformat(),
                                        "available_at": time[1].isoformat()},
                        "member_gross_returns": income,
                        "cost_fraction": None if any(val is None for val in income.values()) else str(
                            D(costs.numerator)/D(costs.denominator)/D(1000))})
    return {"kind": kind, "scope": "historical_research_only", "currency": "USD", "return_basis": "net_total_return",
            "valuation_basis": "split_normalized_session_open", "benchmark_id": "original_parent_pool_incomplete",
            "source": "frozen 02 qualification/labels and original wave21 execution census; modeled eligibility clock",
            "version": sel.body_sha(archive), "license_ref": refs["source_rights"]["path"],
            "cost_policy": "10 bps one way, cents per fill, no reweighting", "periods": periods}


def market_packet(clock, stamp, cache):
    if len(clock) == 4:
        return native.market_grid(clock, stamp, cache)
    quotes, actions, refs = cache
    start, end = [t[:10] for t in clock]
    buy, sell = (D(quotes[day]["open"]) for day in (start, end))
    active = [r for r in actions if start <= r["date"] <= end]
    require(all(r["action"] == "dividend" and start < r["date"] < end and D(r["value"]) >= 0 for r in active)
            and all(D(quotes[day]["volume"]) > 0 for day in (start, end)) and buy > 0 and sell > 0,
            "SPY_ONE_MONTH_OPEN_RETURN_INCOMPLETE")
    income = sum((D(r["value"]) for r in active), D(0))
    gross = (sell + income) / buy - 1
    net = (sell * D(".999") + income) / (buy * D("1.001")) - 1
    evidence = refs | {"opens": [quotes[day] for day in (start, end)], "dividends": active,
                       "fee_bps_each_side": 10}
    return {"market": {"kind": "market", "scope": "historical_research_only", "currency": "USD",
                       "return_basis": "net_total_return", "valuation_basis": "split_normalized_session_open",
                       "benchmark_id": "SPY_historical_research_buy_hold",
                       "cost_policy": "10_bps_buy_and_sell", "source": "pinned local Sharadar funds/actions",
                       "license_ref": refs["license"]["path"], "version": native.document(evidence)[1],
                       "periods": [{"start_at": clock[0], "end_at": clock[1], "available_at": stamp,
                                    "gross_return": str(gross), "cost_fraction": str(gross-net)}]}}, evidence, F(net)


def read_account(path, book, packet, report):
    if len(packet["periods"]) == 3:
        rows = native.read_native(path, book["run_id"])
    else:
        with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True) as db:
            require(db.execute("PRAGMA quick_check").fetchall() == [("ok",)]
                    and db.execute("SELECT run_id FROM portfolio_runs").fetchall() == [(book["run_id"],)],
                    "ONE_PERIOD_NATIVE_SQLITE_WRONG_RUN")
            table = db.execute("SELECT seq,snapshot FROM portfolio_events WHERE run_id=? ORDER BY seq",
                               (book["run_id"],)).fetchall()
            require([seq for seq, _ in table] == list(range(4)), "ONE_PERIOD_NATIVE_SEQUENCE_INCOMPLETE")
            rows = [json.loads(raw) for _, raw in table]
    require(rows == book["events"], "NATIVE_SQLITE_REOPEN_DIVERGENCE")
    held, fees, cash, traded, n = {}, F(0), F(1000), F(0), 0
    by_snap = {}
    rate = F(packet["config"]["fee_bps"], 10000)
    for event in book["events"]:
        if event["kind"] == "rebalance":
            period = packet["periods"][(event["event_upper_seq"]-1)//2]
            require(event["target_id"] == period["target"]["target_id"]
                    and event["as_of"] == period["open_at"]
                    and native.source.utc(period["target"]["target"]["decision_at"]) < native.source.utc(event["as_of"]),
                    "REPLAY_USED_A_DIFFERENT_SIGNAL_OR_CLOCK")
        if event["kind"] == "settle":
            period = packet["periods"][event["event_upper_seq"]//2-1]
            require(event["as_of"] == period["close_at"]
                    and {key: F(pay) for key, pay in event["cash_distributions"].items()} ==
                        {key: native.cents(qty*F(period["cash_per_unit"][key])) for key, qty in held.items()},
                    "NATIVE_LABEL_CASH_DISTRIBUTION_DIVERGENCE")
        for trade in event.get("fills", []):
            key = trade["security_id"]
            size = F(trade["quantity"])
            gross, fee = F(trade["notional"]), F(trade["fee"])
            require(size*10**6 % 1 == 0 and gross == native.cents(size*F(event["price_grid"][key]))
                    and fee == native.cents(gross*rate), "NATIVE_FILL_FEE_MISMATCH")
            side = 1 if trade["side"] == "buy" else -1
            held[key] = held.get(key, F(0)) + side*size
            cash -= side*gross+fee
            fees += fee
            traded += gross
            n += 1
        cash += sum(F(value) for value in event.get("cash_distributions", {}).values())
        held = {key: size for key, size in held.items() if size}
        nav = cash + sum(size*F(event["marks"][key]) for key, size in held.items())
        require({key: F(size) for key, size in event["positions"].items()} == held
                and (F(event["cash"]), F(event["nav_exact"]), F(event["fees_to_date"])) == (cash, nav, fees),
                "INDEPENDENT_03_CASH_POSITION_OR_NAV_DIVERGENCE")
        by_snap[event["event_upper_seq"]] = nav
    require(not held, "NONTERMINAL_RESEARCH_REPLAY")
    if report is not None:
        require(report["source_ledger_id"] == book["events"][-1]["ledger_id"]
                and report["source_ledger_sha256"] == native.document(book)[1]
                and F(report["closing_nav"]) == cash and F(report["fees"]) == fees
                and all(F(row["nav"]) == native.cents(by_snap[row["event_upper_seq"]]) for row in report["valuations"]),
                "ORIGINAL_04_NOT_SAME_AS_INDEPENDENT_03")
    return {"terminal_nav": str(D(cash.numerator)/D(cash.denominator)), "net_total_return_pct": str(
                (D(cash.numerator)/D(cash.denominator)/D(1000)-1)*100),
            "fees_usd": str(D(fees.numerator)/D(fees.denominator)), "fill_count": n,
            "gross_traded_usd": str(D(traded.numerator)/D(traded.denominator)), "run_id": book["run_id"],
            "terminal_event": book["events"][-1]["ledger_id"]}


def run(out):
    stamp = datetime.now(timezone.utc).isoformat()
    originals = [native.bind(path) for path in (CENSUS, INCREMENTS, COMP, LABEL_MONTHS, NATIVE_REPLAY)]
    census = sel.read_json(CENSUS)
    _, label_refs, refs, _, _ = pool.load_inputs()
    contract, _, sessions, batches, schedule = sel.load_source()
    require((refs["eligibility"], refs["quotes"]) == (contract["inputs"]["eligibility"], contract["inputs"]["quotes"]),
            "ORIGINAL_SCOPE_OR_LICENCE_CHANGED")
    expected = pool.schedule([{"score_months": list(MONTHS)}], refs)
    members = pool.read_membership(expected, refs)
    quote_grid = pool.read_quotes(expected, members, refs["quotes"])
    labels = {month: pool.label_rows(month, expected[month], members[month], label_refs[month]) for month in MONTHS}
    selected, metrics, skill = selected_targets(contract, expected, sessions, batches, schedule, members, labels)
    aud = {}
    for month in MONTHS:
        stats, raw = pool.census_one(month, expected[month], members[month], label_refs[month], quote_grid, details=True)
        require(stats == census["periods"][month], "POOL_EXISTING_FROZEN_CENSUS_REPRODUCTION_CHANGED")
        details = [pool.flatten(month, expected[month], members[month], item) for item in raw]
        aud[month] = (stats, details)
    grid = {(f"SHARADAR:{num}", day.isoformat()): item for (num, day), item in quote_grid.items()}
    opens = {month: [stamp.isoformat() for stamp in expected[month][2:]] for month in MONTHS}
    clocks = {name: [*(opens[month][0] for month in months), opens[months[-1]][1]]
              for name, months in WINDOWS.items()}
    cache = native.market_sources(list(clocks.values()), refs["calendar"])
    study, failed = {}, []
    plan = {"initial_usd_per_strategy": "1000.00", "one_way_fee_bps": 10}
    for name, months in WINDOWS.items():
        data, spy_source, spy = market_packet(clocks[name], stamp, cache)
        matched_pool = pool_packet(months, expected, {month: aud[month][1] for month in months}, stamp, census, refs)
        reports = {}
        for factor in (*FACTORS, BLEND):
            try:
                for month in months:
                    for row in selected[factor, month]["target"]["positions"]:
                        seat = row["security_id"]
                        require(all(pool.open_status(grid.get((seat, day[:10]))) == "POSITIVE_FROZEN_DAILY_OPEN"
                                    for day in opens[month]), f"SELECTED_FROZEN_OPEN_UNPROVEN:{month}:{seat}")
                packet = native.source.make_packet(factor, months, selected, labels, label_refs, refs["quotes"],
                                                   grid, plan, opens)
                native.events_for(packet)
            except (ValueError, KeyError, ArithmeticError) as error:
                failed.append({"window": name, "factor": factor, "reason": str(error)})
                continue
            folder = out / (name + "_" + factor.replace(":", "_").replace("+", "_"))
            folder.mkdir()
            versions = {}
            for bps in (10, 0):
                request = packet | {"config": packet["config"] | {"fee_bps": bps}}
                db = folder / f"ledger_{bps}.sqlite3"
                book = native.persist(db, request)
                state = native.bind(db)
                require(native.load_book(db, book["run_id"]) == book and native.persist(db, request) == book
                        and native.bind(db) == state, "ORIGINAL_03_REOPEN_OR_REPLAY_CHANGED")
                report = None
                if bps == 10:
                    ledger = native.report_inputs(book, stamp)
                    report = native.build_report(ledger, data | {matched_pool["kind"]: matched_pool})
                    benchmark = report["benchmarks"]["market"]
                    refusal = report["benchmarks"][matched_pool["kind"]]
                    first_month = months[0]
                    expected_missing = sorted(r["security_id"] for r in aud[first_month][1] if r["outcome"] == "UNKNOWN_SLOT")
                    require(benchmark["status"] == "comparable" and native.percent_matches(
                                benchmark["cumulative_net_return_pct"], spy)
                            and refusal["status"] == "limited" and refusal["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
                            and refusal["missing_members"] == expected_missing, "ORIGINAL_04_POOL_GATE_OR_SPY_COMPARISON")
                    ledger_ref = write(folder / "04_input.json", ledger)
                    report_ref = write(folder / "04_report.json", report)
                audit = read_account(db, book, request, report)
                versions[str(bps)] = audit | {"db": state, "03_packet": write(folder / f"03_packet_{bps}.json", request)}
            reports[factor] = {"ten_bps": versions["10"], "zero_fee_counterfactual": versions["0"],
                               "terminal_realized_fee_scenario_drag_pp": str(D(versions["0"]["net_total_return_pct"])
                                   - D(versions["10"]["net_total_return_pct"])),
                               "market": benchmark, "same_pool_refusal": refusal, "04_input": ledger_ref, "04_report": report_ref}
        delta = {}
        if len(reports) == 3:
            for factor in FACTORS:
                delta[f"blend_minus_{factor}_after_cost_pp"] = str(
                    D(reports[BLEND]["ten_bps"]["net_total_return_pct"])-D(reports[factor]["ten_bps"]["net_total_return_pct"]))
        study[name] = {"months": list(months), "checkpoints": clocks[name], "reports": reports, "incremental_after_cost": delta,
                       "benchmark_input": write(out / f"{name}_benchmark_input.json", data | {matched_pool["kind"]: matched_pool}),
                       "market_source": spy_source}
    require(all(native.bind(Path(ref["path"])) == ref for ref in originals), "ORIGINAL_SHARED_FILES_CHANGED")
    missing = {month: {"census": stats, "unknown": {r["security_id"]: {"entry": r["entry_model_status"],
                 "exit": r["exit_valuation_status"], "label": r["frozen_label_status"]}
                 for r in lines if r["outcome"] == "UNKNOWN_SLOT"}} for month, (stats, lines) in aud.items()}
    return {"status": "BOUNDED_RESEARCH_REPLAY_NO_FORMAL_COMPARABLE_POOL", "at": stamp, "official_adoption": False,
            "no_actual_broker_fills": True, "verification_code": native.bind(Path(__file__)), "source_refs": originals, "verified_frozen_inputs": {
                  "source_rights": refs["source_rights"], "scores": contract["inputs"]["scores"], "quotes": refs["quotes"],
                  "frozen_eligibility": refs["eligibility"], "score_and_calendar_contract": refs["contract"],
                  "labels": {month: label_refs[month] for month in MONTHS}, "original_factor_skill_template": skill},
            "common_increment_independent": metrics, "actual_research": study, "native_refusals": failed,
            "mother_pool_precise_unknown": write(out / "MOTHER_POOL_UNKNOWN.json", missing)}


if __name__ == "__main__":
    label, = sys.argv[1:]
    require(re.fullmatch(r"[a-zA-Z0-9_-]+", label) is not None, "LOCAL_EXCLUSIVE_OUTPUT_REQUIRED")
    out = HERE / label
    out.mkdir()
    print(json.dumps(write(out / "RESULT.json", run(out)), ensure_ascii=False))
