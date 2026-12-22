"""Auditable one-window same-eligible-pool research from the bounded frozen readset."""
from collections import Counter, defaultdict
import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP, localcontext
import gzip
from fractions import Fraction
from hashlib import file_digest
from io import StringIO
import json
import math
from pathlib import Path

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
S = HERE.parent
LANES = S.parent
W20 = S / "wave20"
PINS = {
    "window_matrix": (W20 / "run/window_matrix.json", "8690609cac32f678a27c7bd11787059e0ee98ae16fb0161a9828c01bb0eaae61"),
    "full_run": (W20 / "run/execution_receipt.json", "0c07830b30579b0ff76dcc5810867705c1439f375e0c84c123bb9c8dfe251168"),
    "jagx_original_readback": (W20 / "moderator_jagx_zero_fill/VERIFICATION.json",
                               "d629c1aac7593e88865fbf4cd08216aae5c28e18416520f3c062133a2e53164d"),
    "cash_policy_research": (S / "wave11/cash_policy.json", "bbcaa3dea43085bf1181b77a1231c28f5eb1e0a8b3b9641d44d917bf642fe3f4"),
    "kblm_original_readback": (LANES / "research/wave24/moderator_conditional_03_04/VERIFICATION.json",
                               "7c1c2c6159d3041e289a02adc7bc3dc204398d9e93cf123b5c40cf60ce6185a6"),
}
D = Decimal
CAPITAL = D("1000.00")
UNIT = D("0.000001")
CENT = D("0.01")
RATE = D("0.001")
EPS = D("1e-10")
JAGX = "SHARADAR:157178"
BASE_STATES = {"VERIFIED_FROZEN_COMPLETE", "PREVIOUSLY_CHECKED_READ_ONLY"}


def require(value, reason):
    if not value:
        raise ValueError(reason)


def check_ref(ref):
    path = Path(ref["path"])
    with path.open("rb") as stream:
        sha = file_digest(stream, "sha256").hexdigest()
    require(sha == ref["sha256"] and path.stat().st_size == ref.get("bytes", path.stat().st_size),
            f"INPUT_DIGEST_CHANGED:{path}")
    return path


def load_json(ref):
    return json.loads(check_ref(ref).read_bytes())


def clock(value):
    raw = datetime.fromisoformat(value)
    require(raw.utcoffset() == timedelta(0), "UTC_TIMESTAMP_REQUIRED")
    return raw


def write(name, data):
    (HERE / name).write_text(json.dumps(data, ensure_ascii=False, allow_nan=False, indent=2) + "\n", encoding="utf-8")


def group_table(ref, filters, columns):
    return pq.read_table(check_ref(ref), filters=filters, columns=columns,
                         pre_buffer=False, use_threads=False).to_pylist()


def open_status(row):
    if row is None:
        return "NO_FROZEN_EXACT_OPEN_ROW"
    value = row["open"]
    if value is None or not math.isfinite(value) or value <= 0:
        return "INVALID_FROZEN_OPEN"
    if row["zero_volume"] or row["volume"] is None or not math.isfinite(row["volume"]) or row["volume"] <= 0:
        return "NONPOSITIVE_FROZEN_DAILY_VOLUME"
    if row["field_issue_mask"] != 0:
        return "FROZEN_FIELD_ISSUE"
    return "POSITIVE_FROZEN_DAILY_OPEN"


def cents(value):
    return value.quantize(CENT, rounding=ROUND_HALF_UP)


def entry_size(price, budget):
    lower, upper = 0, int((budget / (price * UNIT)).to_integral_value(rounding=ROUND_DOWN)) + 1
    while upper - lower > 1:
        middle = (upper + lower) // 2
        notional = cents(middle * UNIT * price)
        if notional + cents(notional * RATE) <= budget:
            lower = middle
        else:
            upper = middle
    return lower * UNIT


def load_inputs():
    bound = {key: {"path": str(path), "sha256": sha} for key, (path, sha) in PINS.items()}
    coverage, run, jagx, policy, kblm = [
        load_json(bound[key]) for key in ("window_matrix", "full_run", "jagx_original_readback",
                                         "cash_policy_research", "kblm_original_readback")
    ]
    require(len(coverage) == 46 and [row["order"] for row in coverage] == list(range(1, 47))
            and jagx["new_pair_windows"] == 0 and jagx["zero_fill_security"] == JAGX
            and jagx["known_other_strategy_refusal"] == "LABEL_STATUS:action_unresolved:SHARADAR:191767"
            and jagx["strategy_result"]["closing_nav"] == "862.62"
            and policy["reweight_after_failed_trade"] is False and policy["rename_or_allocate_to_successor"] is False
            and policy["cash_accrual_in_this_scenario"] == policy["cash_cost_in_this_scenario"] == "0",
            "ORIGINAL_PROVENANCE_CHANGED")
    require(kblm["status"] == "PASS_CONDITIONAL_NO_REDEMPTION_RESEARCH_ONLY"
            and {row["window"] for row in kblm["windows"]} == {32, 33, 34}, "KBLM_SCOPE_CHANGED")
    refs = run["inputs"]
    contract = load_json(refs["contract"])
    bound.update({key: refs[key] for key in ("contract", "eligibility", "quotes", "calendar", "frozen_label_manifest",
                                             "target_scan")})
    bound["source_rights"] = contract["rights"]
    bound["eligibility_source"] = contract["inputs"]["eligibility"]
    require(bound["eligibility_source"] == bound["eligibility"], "FROZEN_MEMBERSHIP_SOURCE_MISMATCH")
    check_ref(bound["source_rights"])
    check_ref(bound["frozen_label_manifest"])
    return coverage, run["frozen_label_refs"], bound, jagx, kblm


def schedule(rows, refs):
    indexes = {}
    for entry in csv.DictReader(StringIO(gzip.decompress(check_ref(refs["calendar"]).read_bytes()).decode())):
        session = date.fromisoformat(entry["session_date"])
        indexes.setdefault(session.strftime("%Y%m"), []).append((session, clock(entry["open"]), clock(entry["close"])))
    months = sorted({month for row in rows for month in row["score_months"]})
    expected = {}
    for month in months:
        next_month = (date(int(month[:4]), int(month[-2:]), 28)+timedelta(days=4)).replace(day=1)
        following = (next_month.replace(day=28)+timedelta(days=4)).replace(day=1)
        month_end, _, decided = indexes[month][-1]
        begin_date, begin, _ = indexes[next_month.strftime("%Y%m")][0]
        _, finish, _ = indexes[following.strftime("%Y%m")][0]
        expected[month] = (month_end, decided + timedelta(seconds=1), begin, finish)
        require(begin_date == begin.date(), "CALENDAR_DATE_CLOCK_MISMATCH")
    return expected


def read_membership(expected, refs):
    columns = ["score_month", "eligibility_asof_utc", "last_month_session", "security_id", "permaticker",
               "ticker_canonical", "exchange_reconstructed", "eligibility_unknown", "eligibility_reason",
               "life_start_date", "last_trade_exit_date", "venue_date_precision", "category_snapshot"]
    raw = group_table(refs["eligibility"], [("score_month", "in", sorted(map(int, expected))), ("eligible", "==", True)], columns)
    members = defaultdict(dict)
    for row in raw:
        month, security = str(row["score_month"]), row["security_id"]
        month_end, decision, _, _ = expected[month]
        require(security == f"SHARADAR:{row['permaticker']}" and security not in members[month]
                and row["last_month_session"] == month_end.isoformat()
                and clock(row["eligibility_asof_utc"]) <= decision
                and row["exchange_reconstructed"] == "NASDAQ" and row["eligibility_unknown"] is False,
                f"MEMBERSHIP_IDENTITY_OR_ASOF_MISMATCH:{month}:{security}:{row['exchange_reconstructed']}")
        members[month][security] = row
    require(members.keys() == expected.keys(), "MISSING_ELIGIBILITY_COHORT")
    return members


def read_quotes(expected, members, ref):
    ids = sorted({row["permaticker"] for group in members.values() for row in group.values()})
    days = sorted({stamp.date() for dates in expected.values() for stamp in dates[2:]})
    records = group_table(ref, [("permaticker", "in", ids), ("date", "in", days)],
                          ["permaticker", "date", "ticker", "open", "zero_volume", "volume", "field_issue_mask"])
    grid = {(row["permaticker"], row["date"]): row for row in records}
    require(len(grid) == len(records), "DUPLICATE_FROZEN_BOUNDARY_OPEN")
    return grid


def label_rows(month, time, membership, ref):
    _, decision, begin, end = time
    with check_ref(ref).open(encoding="utf-8", newline="") as handle:
        labels = [row for row in csv.DictReader(handle) if row["horizon_id"] == "1m"]
    rows = {row["security_id"]: row for row in labels}
    require(len(labels) == len(rows) and rows.keys() == membership.keys(), f"FROZEN_MEMBERSHIP_LABEL_MISMATCH:{month}")
    for seat, row in rows.items():
        require(row["period_id"] == month and row["return_unit"] == "decimal"
                and clock(row["signal_available_at"]) == decision < begin < end
                and clock(row["expected_entry_at"]) == begin and clock(row["expected_exit_at"]) == end,
                f"FROZEN_LABEL_EPOCH_MISMATCH:{month}:{seat}")
        require((row["label_status"] == "valid") == bool(row["forward_return"]), "UNKNOWN_LABEL_CONTAINS_RETURN")
        if row["label_status"] == "valid":
            require(clock(row["entry_at"]) == begin and clock(row["exit_at"]) == end
                    and D(row["forward_return"]).is_finite() and D(row["forward_return"]) >= -1,
                    "FROZEN_VALID_LABEL_FIELDS_MISMATCH")
    return rows


def value_status(label, entry, exit_):
    if label["label_status"] != "valid":
        return "FROZEN_" + label["label_status"].upper(), None
    if open_status(entry) != "POSITIVE_FROZEN_DAILY_OPEN":
        return "UNPROVEN_ENTRY_OPEN", None
    if open_status(exit_) != "POSITIVE_FROZEN_DAILY_OPEN":
        return "UNPROVEN_EXIT_OPEN", None
    entry_price, exit_price = D(str(entry["open"])), D(str(exit_["open"]))
    residual = 1 + D(label["forward_return"]) - exit_price / entry_price
    if residual < -EPS:
        return "UNSUPPORTED_WEALTH_DECOMPOSITION", None
    return "FULLY_PRICED", D(0) if abs(residual) <= EPS else entry_price * residual


def opening_outcome(member, entry, begin, budget):
    # Unknown/zero-volume quote remains unknown even if the numeric vendor bar looks too expensive.
    if open_status(entry) != "POSITIVE_FROZEN_DAILY_OPEN":
        return "UNPROVEN_ENTRY_OPEN", None
    if member["life_start_date"] and date.fromisoformat(member["life_start_date"]) > begin.date():
        return "UNPROVEN_ENTRY_INSTRUMENT_LIFECYCLE", None
    if member["last_trade_exit_date"] and date.fromisoformat(member["last_trade_exit_date"]) < begin.date():
        return "UNPROVEN_ENTRY_INSTRUMENT_LIFECYCLE", None
    entry_price = D(str(entry["open"]))
    if UNIT * entry_price > budget:
        return "DEMONSTRATED_MINIMUM_UNIT_ZERO_FILL", D(0)
    qty = entry_size(entry_price, budget)
    if qty == 0:
        return "DEMONSTRATED_MODEL_ROUNDING_ZERO_FILL", qty
    return "MODELED_ENTRY_PASSES", qty


def census_one(month, time, members, label_ref, grid, *, details=False):
    labels = label_rows(month, time, members, label_ref)
    _, _, begin, end = time
    budget = CAPITAL / len(members)
    counts, opens, terminal, label_states = Counter(), Counter(), Counter(), Counter()
    seats = []
    for name, member in sorted(members.items()):
        label = labels[name]
        entry = grid.get((member["permaticker"], begin.date()))
        exit_ = grid.get((member["permaticker"], end.date()))
        entry_status, qty = opening_outcome(member, entry, begin, budget)
        terminal_status, distribution = value_status(label, entry, exit_)
        if entry_status.startswith("DEMONSTRATED_"):
            result = "MODEL_CASH_RETAINED"
        elif entry_status == "MODELED_ENTRY_PASSES" and terminal_status == "FULLY_PRICED":
            result = "COMPLETE_MODELED_SLOT"
        else:
            result = "UNKNOWN_SLOT"
        counts[result] += 1
        opens[entry_status] += 1
        terminal[terminal_status] += 1
        label_states[label["label_status"]] += 1
        if details:
            seats.append((name, member, label, entry, exit_, entry_status, terminal_status, qty, distribution, result))
    return {"score_month": month, "from": begin.isoformat(), "to": end.isoformat(),
            "frozen_mother_n": len(members), "slot_states": dict(counts), "entry_states": dict(opens),
            "terminal_test_states": dict(terminal), "frozen_label_states": dict(label_states)}, seats


def start_candidates(coverage, periods, conditional):
    output = []
    for original in coverage:
        sub = [periods[month] for month in original["score_months"]]
        n = sum(row["frozen_mother_n"] for row in sub)
        counts = Counter()
        for row in sub:
            counts.update(row["slot_states"])
        u = counts["UNKNOWN_SLOT"]
        original_order = original["order"]
        match = (original["state"] in BASE_STATES and original.get("research_policy") == "frozen_labels_only"
                 and all(group.get("market_status") == "comparable" for group in original["strategies"].values()))
        output.append({"order": original_order, "score_months": original["score_months"], "from": original["from"],
                       "to": original["to"], "existing_strategy_pair_state": original["state"],
                       "latest_separate_conditional_pair_verified": original_order in conditional,
                       "first_window_asset_growth_jagx_recovered_only": original_order == 1,
                       "routine_comparison_candidate": match, "frozen_mother_seat_months": n,
                       "unknown_seats": u, "unknown_share_exact": str(Fraction(u, n)),
                       "modeled_unopened_cash_seats": counts["MODEL_CASH_RETAINED"],
                       "priced_modeled_seats": counts["COMPLETE_MODELED_SLOT"]})
    choices = [row for row in output if row["routine_comparison_candidate"]]
    require(bool(choices), "NO_COMPLETE_ORDINARY_STRATEGY_PAIR")
    selected = min(choices, key=lambda row: (Fraction(row["unknown_share_exact"]), row["order"]))
    return output, selected


def settled(qty, entry, exit_, distribution, budget):
    gross_buy, gross_sell = cents(qty * entry), cents(qty * exit_)
    open_fee, close_fee = cents(gross_buy * RATE), cents(gross_sell * RATE)
    income = cents(qty * distribution)
    residual_cash = budget - gross_buy - open_fee
    end = residual_cash + gross_sell - close_fee + income
    require(residual_cash >= 0 and end >= 0, "MODELED_SLOT_BALANCE_NEGATIVE")
    return {"buy_notional": gross_buy, "sell_notional": gross_sell, "buy_fee": open_fee,
            "sell_fee": close_fee, "economic_income": income, "residual_cash_after_buy": residual_cash,
            "ending_value": end, "return": end / budget - 1}


def flatten(month, time, members, seat):
    name, member, label, entry, exit_, entry_status, terminal_status, qty, income, result = seat
    mother_n = len(members)
    budget = CAPITAL / mother_n
    entry_status_label, exit_status_label = open_status(entry), open_status(exit_)
    record = {
        "score_month": month, "security_id": name, "membership_ticker": member["ticker_canonical"],
        "membership_cutoff_utc": member["eligibility_asof_utc"], "decision_at": time[1].isoformat(),
        "entry_at": time[2].isoformat(), "exit_at": time[3].isoformat(),
        "life_start_date": member["life_start_date"], "last_trade_exit_date": member["last_trade_exit_date"],
        "eligibility_reason": member["eligibility_reason"], "venue_date_precision": member["venue_date_precision"],
        "exchange_at_decision": member["exchange_reconstructed"], "category_snapshot": member["category_snapshot"],
        "parent_denominator": mother_n, "slot_weight_exact": "1/" + str(mother_n), "starting_slot_usd": str(budget),
        "entry_proof": entry_status_label, "exit_proof": exit_status_label,
        "entry_quote_ticker": entry["ticker"] if entry else "",
        "exit_quote_ticker": exit_["ticker"] if exit_ else "",
        "entry_open": str(entry["open"]) if entry and entry["open"] is not None else "",
        "exit_open": str(exit_["open"]) if exit_ and exit_["open"] is not None else "",
        "entry_daily_volume": str(entry["volume"]) if entry and entry["volume"] is not None else "",
        "exit_daily_volume": str(exit_["volume"]) if exit_ and exit_["volume"] is not None else "",
        "entry_field_issue_mask": entry["field_issue_mask"] if entry else "",
        "exit_field_issue_mask": exit_["field_issue_mask"] if exit_ else "",
        "frozen_label_status": label["label_status"], "frozen_label_return": label["forward_return"],
        "entry_model_status": entry_status, "exit_valuation_status": terminal_status,
        "modeled_quantity": str(qty) if qty is not None else "", "outcome": result,
        "buy_notional": "", "sell_notional": "", "buy_fee": "", "sell_fee": "",
        "cash_income_per_unit": "", "economic_income": "", "residual_cash_after_buy": "",
        "ending_value": "", "modeled_return": "",
    }
    if result == "COMPLETE_MODELED_SLOT":
        stats = settled(qty, D(record["entry_open"]), D(record["exit_open"]), income, budget)
        record.update({k: str(v) for k, v in stats.items() if k != "return"})
        record.update(cash_income_per_unit=str(income), modeled_return=str(stats["return"]))
    elif result == "MODEL_CASH_RETAINED":
        record.update(buy_notional="0", sell_notional="0", buy_fee="0", sell_fee="0", economic_income="0",
                      residual_cash_after_buy=str(budget), ending_value=str(budget), modeled_return="0")
    elif qty is not None and qty > 0:
        # The later valuation remains unknown. The admissible purchase may still be accounted for.
        notional = cents(qty * D(record["entry_open"]))
        fee = cents(notional * RATE)
        record.update(buy_notional=str(notional), buy_fee=str(fee), residual_cash_after_buy=str(budget - notional - fee))
    return record


def result_period(summary, records):
    n = summary["frozen_mother_n"]
    priced = [row for row in records if row["outcome"] == "COMPLETE_MODELED_SLOT"]
    cash = [row for row in records if row["outcome"] == "MODEL_CASH_RETAINED"]
    unknown = [row for row in records if row["outcome"] == "UNKNOWN_SLOT"]
    entry_known_unknown = [row for row in unknown if row["entry_model_status"] == "MODELED_ENTRY_PASSES"]
    valid = [row for row in records if row["frozen_label_status"] == "valid"]
    total = sum((D(row["modeled_return"]) for row in priced), D(0))
    label_sum = sum((D(row["frozen_label_return"]) for row in valid), D(0))
    money = lambda rows, key: sum((D(row[key]) for row in rows if row[key] != ""), D(0))
    denom, dropped = D(len(priced)), D(len(cash) + len(priced))
    require(len(priced) + len(cash) + len(unknown) == n and denom > 0, "PARTITION_CHANGED")
    return {
        **summary, "frozen_gross_known_only_mean": str(label_sum / len(valid)),
        "frozen_gross_labels_mother_contribution": str(label_sum / n),
        "frozen_formal_full_return": str(label_sum / n) if len(valid) == n else None,
        "research_model_full_return": str(total / n) if not unknown else None,
        "known_net_contribution_at_mother_denominator": str(total / n),
        "nonnegative_ending_wealth_lower_bound_only": str((total - len(unknown)) / n),
        "ex_post_priced_only_net_mean": str(total / denom),
        "ex_post_drop_unknown_keep_model_cash_mean": str(total / dropped),
        "priceable_subset_minus_known_mother_contribution_pp": str((total / denom - total / n) * 100),
        "removed_unknown_share_exact": str(Fraction(len(unknown), n)),
        "removed_cash_and_unknown_share_exact": str(Fraction(len(cash) + len(unknown), n)),
        "unopened_cash_budget_usd": str(CAPITAL * len(cash) / n),
        "unknown_budget_usd": str(CAPITAL * len(unknown) / n),
        "unknown_after_model_buy": len(entry_known_unknown),
        "entry_unpriced_or_lifecycle_unknown": len(unknown) - len(entry_known_unknown),
        "priced_model_buy_and_sale_fees_usd": str(money(priced, "buy_fee") + money(priced, "sell_fee")),
        "known_model_buys_of_unknown_ending_slots_fees_usd": str(money(entry_known_unknown, "buy_fee")),
        "priced_model_cash_distributions_usd": str(money(priced, "economic_income")),
        "actual_available_broker_cash_at_close": None,
    }


def anchored_report(selected, source_row):
    require(source_row["state"] == "VERIFIED_FROZEN_COMPLETE", "EXPECTED_RECORDED_WAVE20_PAIR")
    clock_ = [selected[0]["from"], *(item["to"] for item in selected)]
    results = {}
    for factor in ("Mom12m", "AssetGrowth"):
        summary = source_row["strategies"][factor]
        ref = summary["files"]["04_report.json"]
        report = load_json(ref)
        original_input = load_json(summary["files"]["04_input.json"])
        from hashlib import sha256
        book_ref = summary["files"]["03_book.json"]
        book = load_json(book_ref)
        book_hash = sha256(json.dumps(book, sort_keys=True,
                                  separators=(",", ":"), allow_nan=False).encode()).hexdigest()
        require(book["run_id"] == summary["run_id"] and book_hash == report["source_ledger_sha256"]
                and original_input["source_ledger_sha256"] == report["source_ledger_sha256"]
                and [clock(row["at"]) for row in report["valuations"]] == list(map(clock, clock_))
                and report["benchmarks"]["eligible_universe_equal_weight"]["status"] == "missing"
                and report["benchmarks"]["market"]["status"] == "comparable"
                and report["net_return_pct"] == summary["net_return_pct"]
                and report["opening_nav"] == "1000.00", f"ORIGINAL_04_WINDOW_SCOPE_CHANGED:{factor}")
        results[factor] = {
            "report_ref": ref, "source_book_ref": book_ref, "04_input_ref": summary["files"]["04_input.json"],
            "report_id": report["report_id"], "closing_nav": report["closing_nav"], "net_return_pct": report["net_return_pct"],
            "fees": report["fees"], "fills": summary["fills"], "market_spy": report["benchmarks"]["market"],
            "original_formal_same_pool": report["benchmarks"]["eligible_universe_equal_weight"],
        }
    return results


def compound(periods, metric):
    wealth = D(1)
    for row in periods:
        wealth *= 1 + D(row[metric])
    return wealth - 1


def run():
    coverage, label_refs, refs, jagx, kblm = load_inputs()
    expected = schedule(coverage, refs)
    members = read_membership(expected, refs)
    grid = read_quotes(expected, members, refs["quotes"])
    snapshots = {month: census_one(month, expected[month], members[month], label_refs[month], grid)[0]
                 for month in expected}
    conditional = {row["window"] for row in kblm["windows"]}
    matrix, choice = start_candidates(coverage, snapshots, conditional)
    write("coverage_census.json", {"windows": matrix, "periods": snapshots, "selected": choice,
                                   "selection_rule": "Routine existing two-strategy window with minimum unknown seat-month share; stable source ordinal breaks ties; no realized returns used for sorting."})
    aggregate, rows = [], []
    for month in choice["score_months"]:
        summary, seats = census_one(month, expected[month], members[month], label_refs[month], grid, details=True)
        detailed = [flatten(month, expected[month], members[month], seat) for seat in seats]
        rows.extend(detailed)
        aggregate.append(result_period(summary, detailed))
    originals = anchored_report(aggregate, coverage[choice["order"] - 1])
    diagnostic_priced = compound(aggregate, "ex_post_priced_only_net_mean")
    diagnostic_cash = compound(aggregate, "ex_post_drop_unknown_keep_model_cash_mean")
    downside = compound(aggregate, "nonnegative_ending_wealth_lower_bound_only")
    secondary = {key: {"minus_priced_only_diagnostic_pp": str(D(row["net_return_pct"]) - 100 * diagnostic_priced),
                       "minus_drop_unknown_keep_cash_diagnostic_pp": str(D(row["net_return_pct"]) - 100 * diagnostic_cash)}
                 for key, row in originals.items()}
    jagx_selected = [row for row in rows if row["security_id"] == JAGX]
    require(len(jagx_selected) == 3 and all(row["outcome"] == "MODEL_CASH_RETAINED" for row in jagx_selected),
            "JAGX_REAL_WINDOW_ZERO_FILL_NOT_PROVED")
    with (HERE / "selected_window_seats.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=tuple(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    result = {
        "status": "ISSUES_FORMAL_SAME_POOL_STILL_UNKNOWN",
        "selected_window": choice, "periods": aggregate, "input_refs": refs, "selected_label_refs": {
            month: label_refs[month] for month in choice["score_months"]}, "original_strategy_reports": originals,
        "old_jagx_carry_verified": {"old_validation_status": jagx["status"], "old_single_strategy_nav": "862.62",
                                    "new_pair_windows_in_old_case": 0, "old_other_refusal": jagx["known_other_strategy_refusal"]},
        "jagx_three_selected_months": jagx_selected,
        "quarterly_full_mother_return": None, "formal_same_pool_windows_added": 0,
        "rebalanced_priced_only_diagnostic_net_decimal": str(diagnostic_priced),
        "rebalanced_drop_unknown_keep_cash_diagnostic_net_decimal": str(diagnostic_cash),
        "benchmark_model_hypothetical_all_unknown_lose_full_slot_lower_bound_net_decimal": str(downside),
        "strategy_diagnostic_differences_only": secondary,
        "period_simulation_conventions": {
            "starting_per_period_usd": str(CAPITAL), "units": str(UNIT), "fees_per_side": str(RATE),
            "funding_policy": "Equal fixed slot per frozen mother member. Independent financing per monthly interval; no redistribution. Validated zero-size entries hold cash. Missing entry, exit or economics remain unknown.",
            "valuation": "Strict positive licensed normalized opening plus volume and field checks; frozen legal economics; modeled gross quotes and price-to-wealth residual credited at scheduled endpoint.",
            "liquidation": "Buy and liquidate each priced slot once per monthly interval; compounding these ex-post diagnostics is hypothetical, not native continuous strategy turnover.",
            "inference": "window selection is post-period data completeness, no strategy rankings or realized returns in the rule. Results are not independent samples or production execution.",
            "production_use": False,
        },
    }
    write("comparison.json", result)
    print(json.dumps({"order": choice["order"], "mother_seat_months": len(rows),
                      "unknown": choice["unknown_seats"], "cash": choice["modeled_unopened_cash_seats"],
                      "priced": choice["priced_modeled_seats"], "formal_windows_added": 0}, ensure_ascii=False))


if __name__ == "__main__":
    with localcontext() as context:
        context.prec = 48
        run()
