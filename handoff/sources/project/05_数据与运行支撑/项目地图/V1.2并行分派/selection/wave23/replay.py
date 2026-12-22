"""Read frozen 02 data, project a named cash counterfactual, and run the native 04."""
from collections import Counter, defaultdict
from copy import deepcopy
from csv import DictReader
from datetime import date, datetime, time, timedelta
from decimal import Decimal, localcontext
from fractions import Fraction
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from zoneinfo import ZoneInfo
import gzip
import json

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
SELECTION = HERE.parent
W21 = SELECTION / "wave21" / "moderator_readback_1559"
W22 = SELECTION / "wave22"
PORTAL = SELECTION.parent / "portal" / "performance.py"
KIND = "eligible_universe_equal_weight"
MONTHS = ("202012", "202101", "202102")
COUNTS = dict(zip(MONTHS, (2590, 2629, 2680)))
AMOUNT = 1000
RECONSTRUCTED = "reconstructed_clock_unknowns_retained"
CANDIDATE = "reconstructed_clock_independent_monthly_unopened_cash_counterfactual"
ARCHIVE = "attested_archival_readback_clock"
SPECS = {
    ("202012", "SHARADAR:185751"): ("entry", "636220303", "2020-12-31T20:00:00-05:00", "2021-01-05"),
    ("202012", "SHARADAR:191495"): ("entry", "05591B109", "2020-12-31T20:00:00-05:00", "2021-01-05"),
    ("202101", "SHARADAR:197133"): ("entry", "253922108", None, "2021-02-01"),
    ("202101", "SHARADAR:633455"): ("exit", "457821304", None, "2021-02-10"),
    ("202101", "SHARADAR:633502"): ("exit", "62401M205", None, "2021-02-11"),
    ("202101", "SHARADAR:633512"): ("exit", "00165R200", None, "2021-02-05"),
    ("202102", "SHARADAR:124358"): ("entry", "00401C108", "2021-02-26T20:00:00-05:00", "2021-03-02"),
    ("202102", "SHARADAR:195389"): ("entry", "22228P302", None, "2021-03-01"),
}
ASSEMBLY_NOTE = {
    "INAQU": "Unit-component and successor entitlement for the modeled holding, exact qualifying March 1 opening valuation for each received component, plus receipt/availability if cash or sale is claimed.",
    "MCACU": "Unit decomposition and public right conversion tied to the modeled holding, exact qualifying March 1 component opening valuation, plus receipt/availability if cash or sale is claimed.",
    "AMCIU": "Unit decomposition and warrant continuity tied to the modeled holding, exact qualifying March 1 component opening valuation, plus receipt/availability if cash or sale is claimed.",
}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def rows(path):
    with path.open(encoding="utf-8", newline="") as handle:
        return list(DictReader(handle))


def write(name, data):
    (HERE / name).write_text(json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                             encoding="utf-8")


def stamp(raw):
    return datetime.fromisoformat(raw)


def key(row):
    return row["score_month"], row["security_id"]


def ref(path):
    return {"path": str(path.relative_to(ROOT)), "sha256": sha256(path.read_bytes()).hexdigest(),
            "bytes": path.stat().st_size}


def pin(binding):
    path = ROOT / binding["path"]
    observed = ref(path)
    require(observed["sha256"] == binding["sha256"], f"SOURCE_SHA_MISMATCH:{observed['path']}")
    require("bytes" not in binding or observed["bytes"] == binding["bytes"], f"SOURCE_SIZE_MISMATCH:{path}")
    return path


def read_frozen_inputs(comparison):
    references = comparison["input_refs"]
    membership = defaultdict(dict)
    for row in pq.read_table(pin(references["eligibility"]), columns=[
            "score_month", "security_id", "permaticker", "exchange_reconstructed",
            "eligibility_unknown", "eligibility_asof_utc", "ticker_canonical", "category_snapshot",
        ], filters=[("score_month", "in", list(map(int, MONTHS))), ("eligible", "==", True)]).to_pylist():
        month, security = str(row["score_month"]), row["security_id"]
        require(security == f"SHARADAR:{row['permaticker']}" and security not in membership[month]
                and row["exchange_reconstructed"] == "NASDAQ" and row["eligibility_unknown"] is False,
                "FROZEN_ELIGIBILITY_IDENTITY_OR_VENUE")
        membership[month][security] = row
    require({month: len(group) for month, group in membership.items()} == COUNTS, "FROZEN_MOTHER_COUNT_CHANGED")

    with gzip.open(pin(references["calendar"]), "rt", encoding="utf-8", newline="") as handle:
        sessions = list(DictReader(handle))
    month_names = ("2020-12", "2021-01", "2021-02", "2021-03", "2021-04")
    by_month = {month: [row for row in sessions if row["session_date"].startswith(month)] for month in month_names}
    clocks = {
        month: (
            stamp(by_month[month_names[i]][-1]["close"]),
            stamp(by_month[month_names[i + 1]][0]["open"]),
            stamp(by_month[month_names[i + 2]][0]["open"]),
        )
        for i, month in enumerate(MONTHS)
    }
    labels = {}
    for month in MONTHS:
        official = rows(pin(comparison["selected_label_refs"][month]))
        labels[month] = {row["security_id"]: row for row in official if row["horizon_id"] == "1m"}
        require(len(official) == 3 * COUNTS[month] and labels[month].keys() == membership[month].keys(),
                "FROZEN_LABEL_MEMBERSHIP_MISMATCH")
    return membership, clocks, labels


def get_seats(membership, clocks, labels):
    seats = defaultdict(dict)
    for row in rows(W21 / "selected_window_seats.csv"):
        month, security = key(row)
        member, label = membership[month][security], labels[month][security]
        cutoff, start, end = clocks[month]
        require(security not in seats[month]
                and row["membership_ticker"] == member["ticker_canonical"]
                and row["category_snapshot"] == member["category_snapshot"]
                and stamp(row["membership_cutoff_utc"]) == stamp(str(member["eligibility_asof_utc"])) == cutoff
                and stamp(row["decision_at"]) == cutoff + timedelta(seconds=1)
                and stamp(row["entry_at"]) == start == stamp(label["expected_entry_at"])
                and stamp(row["exit_at"]) == end == stamp(label["expected_exit_at"])
                and row["frozen_label_status"] == label["label_status"]
                and row["frozen_label_return"] == label["forward_return"]
                and int(row["parent_denominator"]) == COUNTS[month]
                and Fraction(row["slot_weight_exact"]) == Fraction(1, COUNTS[month]),
                f"FROZEN_SEAT_BINDING_MISMATCH:{month}:{security}")
        seats[month][security] = row
    for month in MONTHS:
        require(seats[month].keys() == membership[month].keys(), "REPLAY_MEMBERSHIP_MISMATCH")
    return seats


def bind_states(seats, review, identities, security_master, quotes, public_reads):
    reviewed = {key(row): row for row in review["cases"] if row["case_state"] == "OFFICIAL_ORIGINAL_ISSUE_SUSPENDED"}
    require(reviewed.keys() == SPECS.keys() and len(review["cases"]) == 26, "WAVE22_EIGHT_SEAT_SCOPE_CHANGED")
    unresolved = {key(row) for row in rows(W21 / "UNRESOLVED_SEATS.csv")}
    require(len(unresolved) == 68 and SPECS.keys() <= unresolved, "PRIOR_UNKNOWN_SCOPE_CHANGED")
    number_ids = {int(security.split(":")[1]) for _, security in SPECS}
    master = {int(row["permaticker"]): row for row in rows(security_master)
              if int(row["permaticker"]) in number_ids}
    require(master.keys() == number_ids, "ORIGINAL_MASTER_ID_MISSING")
    dates = {stamp(reviewed[k]["requested_open_at"]).date() for k in SPECS}
    direct_quotes = pq.read_table(quotes, columns=["permaticker", "date"], filters=[
        ("permaticker", "in", sorted(number_ids)), ("date", "in", sorted(dates)),
    ]).to_pylist()
    quote_keys = {(row["permaticker"], row["date"]) for row in direct_quotes}
    captured = {(row["facility"], row["date"]): row for source in public_reads for row in source["volumes"]
                if row["validated_data_file"] and row["status"] == 200}
    require(Counter(row["family"] for row in captured.values()) == {"FINRA": 8, "NYSE": 20},
            "PUBLIC_DAILY_READ_COVERAGE_CHANGED")
    result = []
    for (month, security), (side, cusip, halt_after, suspension) in SPECS.items():
        number = int(security.split(":")[1])
        venue = identities[str(number)]
        audit = reviewed[(month, security)]
        seat = seats[month][security]
        requested = stamp(seat[f"{side}_at"])
        exchange_time = requested.astimezone(ZoneInfo("America/New_York"))
        require(venue["venue"] == "XNAS" and venue["cusip"] == cusip == audit["historical_cusip"]
                and cusip in master[number]["cusips"].split()
                and master[number]["ticker"] == seat["membership_ticker"]
                and venue["symbol"] == audit["actual_2021_symbol"]
                and audit["audited_side"] == side and requested == stamp(audit["requested_open_at"])
                and exchange_time.time() == time(9, 30)
                and date.fromisoformat(venue["last_trading_session"]) < exchange_time.date()
                and date.fromisoformat(venue["no_market_from"]) <= exchange_time.date()
                and (requested >= stamp(halt_after) if halt_after else date.fromisoformat(suspension) <= exchange_time.date())
                and audit["eligible_open_price"] is None and audit["eligible_open_executable_size"] is None
                and audit["frozen_quotes"][side] is None and (number, requested.date()) not in quote_keys
                and seat["frozen_label_status"] == "missing_quote" and not seat["frozen_label_return"]
                and seat[f"{side}_proof"] == "NO_FROZEN_EXACT_OPEN_ROW",
                f"OFFICIAL_IDENTITY_TIME_OR_QUOTE_CONFLICT:{month}:{security}")
        reused = audit["known_reused_symbol_rows_for_other_security"]
        require((len(reused) == 6 and venue["other_same_symbol_after"] == "25432X102")
                if security == "SHARADAR:197133" else not reused, "SAME_SYMBOL_CUSIP_CONFLICT")
        for row in reused:
            capture = captured[(row["facility"], requested.strftime("%Y%m%d"))]
            aggregate = capture["rows"].get(venue["symbol"])
            require(aggregate and capture["url"] == row["url"] and aggregate["raw_row"] == row["raw_row"],
                    "REUSED_SYMBOL_SOURCE_MISSING")
        entering = side == "entry"
        require((not seat["entry_open"] and not seat["modeled_quantity"]) if entering else (
            seat["entry_model_status"] == "MODELED_ENTRY_PASSES" and Decimal(seat["modeled_quantity"]) > 0
            and Decimal(seat["entry_open"]) > 0), "MODEL_HOLDING_STATE_CONFLICT")
        budget = Fraction(AMOUNT, COUNTS[month]) if entering else None
        result.append({
            "score_month": month, "security_id": security,
            "frozen_ticker": seat["membership_ticker"], "historical_ticker": venue["symbol"],
            "cusip": cusip, "security_class": venue["class"], "venue": "XNAS",
            "side": side, "opening_utc": requested.isoformat(), "opening_exchange_local": exchange_time.isoformat(),
            "last_trading_session": venue["last_trading_session"], "halt_after_exchange_time": halt_after,
            "suspension_effective_session": suspension, "no_market_from_session": venue["no_market_from"],
            "effective_time_precision": "after_after_hours_timestamp" if halt_after else "effective_session",
            "official_basis": venue["market_note"], "official_sources": venue["sources"],
            "opening_price": None, "opening_executable_size": None, "modeled_fill_units": "0",
            "observed_security_return": None, "actual_broker_cash_available": None,
            "historical_project_notice_receipt_at": None,
            "frozen_label_status": seat["frozen_label_status"], "frozen_label_return": None,
            "modeled_entry_price_if_held": seat["entry_open"] or None,
            "modeled_units_held_at_exit_attempt": seat["modeled_quantity"] or None,
            "frozen_denominator": COUNTS[month], "cash_counterfactual": ({
                "slot_weight_exact": str(Fraction(1, COUNTS[month])),
                "same_unopened_budget_usd_exact": str(budget), "terminal_cash_usd_exact": str(budget),
                "net_cash_return": "0", "accrual": "0", "trade_fees": "0",
            } if entering else None),
            "terminal_wealth_observed": None,
            "disposition": "ENTRY_UNFILLED_RESEARCH_CASH_CANDIDATE" if entering else "EXIT_UNFILLED_TERMINAL_UNKNOWN",
            "other_same_symbol_cusip": venue.get("other_same_symbol_after"),
            "same_day_other_cusip_aggregate_records": reused,
            "minimum_remaining_evidence": (
                "Decision adopting cash treatment and actual historical eligibility evidence for formal use. "
                "Unchanged original stock label also needs any separately authorized frozen-label correction."
                if entering else ASSEMBLY_NOTE[venue["symbol"]]),
        })
    return result


def candidate_returns(states, scenario):
    require(scenario in (RECONSTRUCTED, CANDIDATE, ARCHIVE), "CASH_SCENARIO_FORMAL_PROJECTION_FORBIDDEN")
    seen = set()
    projection = {}
    for state in states:
        k = key(state)
        require(k in SPECS and k not in seen, "STATE_NOT_BOUND_TO_FROZEN_SEAT")
        seen.add(k)
        side, cusip, _, _ = SPECS[k]
        require(state["side"] == side and state["cusip"] == cusip, "ORIGINAL_SECURITY_OR_SIDE_REQUIRED")
        require(state["observed_security_return"] is None and state["opening_price"] is None
                and state["opening_executable_size"] is None, "NO_ORIGINAL_EXECUTABLE_OPEN_OR_STOCK_RETURN")
        cash = state["cash_counterfactual"]
        require(side == "entry" or cash is None, "HELD_EXIT_CANNOT_BECOME_CASH")
        if cash is None:
            continue
        require(side == "entry" and state["modeled_units_held_at_exit_attempt"] is None,
                "CASH_REQUIRES_UNOPENED_MONTHLY_SLOT")
        expected = Fraction(AMOUNT, COUNTS[k[0]])
        require(Fraction(cash["same_unopened_budget_usd_exact"]) == expected
                and Fraction(cash["terminal_cash_usd_exact"]) == expected and
                cash["net_cash_return"] == cash["accrual"] == cash["trade_fees"] == "0",
                "CASH_BUDGET_OR_ASSUMPTIONS_MISMATCH")
        if scenario == CANDIDATE:
            projection[k] = "0"
    require(seen == SPECS.keys(), "MISSING_OFFICIAL_STATE")
    return projection


def validate_population(packet, seats, clocks):
    require(len(packet["periods"]) == len(MONTHS), "FROZEN_PERIOD_COUNT_MISMATCH")
    for month, period in zip(MONTHS, packet["periods"]):
        members = period["eligibility"]["members"]
        require(len(members) == COUNTS[month] and set(members) == seats[month].keys(),
                "FROZEN_MOTHER_MEMBERSHIP_CHANGED")
        require(tuple(map(stamp, (period["start_at"], period["end_at"]))) == clocks[month][1:],
                "FROZEN_OPENING_WINDOW_CHANGED")
        require(period["member_gross_returns"].keys() == seats[month].keys(), "RETURN_SEAT_AUDIT_MAP_INCOMPLETE")


def build_packet(scenario, ledger, seats, states, clocks, archive_at, outcome_available, license_ref):
    projection = candidate_returns(states, scenario)
    periods = []
    for month in MONTHS:
        cutoff, start, end = clocks[month]
        costs = Decimal(0)
        returns = {}
        for security, row in sorted(seats[month].items()):
            category = row["outcome"]
            if category == "COMPLETE_MODELED_SLOT":
                fees = Decimal(row["buy_fee"]) + Decimal(row["sell_fee"])
                costs += fees
                # Independent from the archived return field: recompute pre-fee return from model cash.
                with localcontext() as context:
                    context.prec = 45
                    returns[security] = str((Decimal(row["ending_value"]) + fees) *
                                            COUNTS[month] / AMOUNT - 1)
            elif category == "MODEL_CASH_RETAINED":
                require(Decimal(row["modeled_return"]) == 0, "PRIOR_CASH_RETURN_NOT_ZERO")
                returns[security] = "0"
            else:
                require(category == "UNKNOWN_SLOT", "WAVE21_SLOT_STATE_UNKNOWN")
                returns[security] = projection.get((month, security))
        periods.append({
            "start_at": start.isoformat(), "end_at": end.isoformat(), "available_at": outcome_available,
            "cost_fraction": str(costs / AMOUNT),
            "eligibility": {
                "snapshot_id": f"wave23-replay-frozen-02-{month}", "complete": True,
                "members": sorted(seats[month]), "as_of": cutoff.isoformat(),
                "available_at": archive_at if scenario == ARCHIVE else (cutoff + timedelta(seconds=1)).isoformat(),
            },
            "member_gross_returns": returns,
        })
    packet = {
        "kind": KIND, "scope": ledger["scope"], "currency": ledger["currency"],
        "valuation_basis": ledger["valuation_basis"], "return_basis": ledger["return_basis"],
        "benchmark_id": f"wave23-{scenario}", "source": "Wave21 frozen research inputs and Wave22 public market notices",
        "version": "wave23-isolated-v1", "license_ref": license_ref,
        "cost_policy": "Wave21 fee total for 7769 completed modeled slots. Unresolved full-period costs and returns are not imputed.",
        "periods": periods,
    }
    validate_population(packet, seats, clocks)
    return packet


def reject(action, expected):
    try:
        action()
    except ValueError as error:
        require(str(error) == expected, f"UNEXPECTED_REJECTION:{error}")
        return str(error)
    raise ValueError(f"UNEXPECTED_ACCEPTANCE:{expected}")


def negative_controls(states, packet, seats, clocks):
    tests = {}
    omitted = deepcopy(packet)
    del omitted["periods"][0]["eligibility"]["members"][0]
    tests["denominator_deletion"] = reject(lambda: validate_population(omitted, seats, clocks),
                                             "FROZEN_MOTHER_MEMBERSHIP_CHANGED")
    shifted = deepcopy(packet)
    shifted["periods"][0]["start_at"] = (clocks["202012"][1] + timedelta(seconds=1)).isoformat()
    tests["one_second_opening_shift"] = reject(lambda: validate_population(shifted, seats, clocks),
                                               "FROZEN_OPENING_WINDOW_CHANGED")
    tests["formal_promotion"] = reject(lambda: candidate_returns(states, "formal"),
                                       "CASH_SCENARIO_FORMAL_PROJECTION_FORBIDDEN")
    for name, security, attr, value, expected in (
        ("held_exit_cash", "SHARADAR:633455", "cash_counterfactual", states[0]["cash_counterfactual"],
         "HELD_EXIT_CANNOT_BECOME_CASH"),
        ("fabricated_stock_zero", "SHARADAR:185751", "observed_security_return", "0",
         "NO_ORIGINAL_EXECUTABLE_OPEN_OR_STOCK_RETURN"),
        ("same_ticker_other_cusip", "SHARADAR:197133", "cusip", "25432X102", "ORIGINAL_SECURITY_OR_SIDE_REQUIRED"),
    ):
        altered = deepcopy(states)
        next(state for state in altered if state["security_id"] == security)[attr] = value
        tests[name] = reject(lambda: candidate_returns(altered, CANDIDATE), expected)
    return tests


def check_packets(packets, seats, original_coverage):
    monthly = []
    for idx, month in enumerate(MONTHS):
        baseline = packets[RECONSTRUCTED]["periods"][idx]["member_gross_returns"]
        scenario = packets[CANDIDATE]["periods"][idx]["member_gross_returns"]
        b_counts = Counter(row["outcome"] for row in seats[month].values())
        require(b_counts == original_coverage[idx]["slot_states"], "ORIGINAL_COVERAGE_COUNTS_DIFFER")
        changed = {security for security in baseline if baseline[security] != scenario[security]}
        valid_changes = {security for (m, security), spec in SPECS.items() if m == month and spec[0] == "entry"}
        require(changed == valid_changes and all(baseline[s] is None and scenario[s] == "0" for s in changed),
                "CANDIDATE_RETURNS_CHANGED_OUTSIDE_APPROVED_CASES")
        contributions = []
        for lane in (baseline, scenario):
            contributions.append(sum(Fraction(v) for v in lane.values() if v is not None) / COUNTS[month])
        require(contributions[0] == contributions[1], "ZERO_CASH_CHANGED_KNOWN_GROSS_CONTRIBUTION")
        formal_unknown = Counter(r["frozen_label_status"] for r in seats[month].values())
        require(formal_unknown == original_coverage[idx]["frozen_label_states"], "ORIGINAL_LABEL_COVERAGE_CHANGED")
        monthly.append({
            "score_month": month, "frozen_mother_n": COUNTS[month],
            "frozen_horizon_1m_missing_numeric_labels": COUNTS[month] - formal_unknown["valid"],
            "research_unknown_without_cash_overlay": sum(v is None for v in baseline.values()),
            "research_unknown_with_cash_overlay": sum(v is None for v in scenario.values()),
            "new_unopened_cash_seats": len(changed),
            "added_cash_weight_exact": str(Fraction(len(changed), COUNTS[month])),
            "added_cash_budget_usd_exact": str(Fraction(len(changed) * AMOUNT, COUNTS[month])),
            "known_gross_mother_contribution_difference_exact": "0",
            "full_formal_and_scenario_returns": None,
        })
    return monthly


def run_native(portal, packets, strategies, market, states, monthly):
    reports, evidence = {}, {}
    for strategy, binding in strategies.items():
        ledger = read(pin(binding["04_input_ref"]))
        original = read(pin(binding["report_ref"]))
        pin(binding["source_book_ref"])
        baseline = portal.build_report(ledger, market)
        require(baseline == original and baseline["benchmarks"][KIND]["status"] == "missing",
                "ORIGINAL_04_REPLAY_DIFFERS")
        per_strategy = {}
        for scenario, packet in packets.items():
            native = portal.build_report(ledger, {**market, KIND: packet})
            same_pool = native["benchmarks"][KIND]
            expected = "ELIGIBILITY_NOT_POINT_IN_TIME" if scenario == ARCHIVE else "ELIGIBLE_MEMBER_RETURN_MISSING"
            require(same_pool["reason"] == expected, f"NATIVE_REJECT_REASON_MISMATCH:{scenario}")
            require(set(field for field in native if native[field] != original[field])
                    == {"report_id", "benchmark_input_sha256", "benchmarks"}
                    and native["benchmarks"]["market"] == original["benchmarks"]["market"]
                    and "active_return_percentage_points" not in same_pool,
                    "STRATEGY_MARKET_OR_FORMAL_COMPARISON_CHANGED")
            per_strategy[scenario] = native
        working_points = baseline["valuations"]
        individual = {}
        for scenario in (RECONSTRUCTED, CANDIDATE):
            packet = packets[scenario]
            individual[scenario] = []
            for i, period in enumerate(packet["periods"]):
                points = working_points[i:i + 2]
                one = {**packet, "periods": [period]}
                native = portal.benchmark_result(KIND, one, ledger, points)
                expected_missing = sorted(s for s, ret in period["member_gross_returns"].items() if ret is None)
                require(native["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
                        and native["missing_members"] == expected_missing, "NATIVE_MONTHLY_UNKNOWN_MISMATCH")
                require(len(expected_missing) == monthly[i]["research_unknown_with_cash_overlay"
                        if scenario == CANDIDATE else "research_unknown_without_cash_overlay"],
                        "NATIVE_MONTHLY_MISSING_COUNT_MISMATCH")
                individual[scenario].append(native)
                # Native 04 ignores explanatory state fields. Projection must happen before this interface.
                typed = {**period, "slot_states": [s for s in states if s["score_month"] == MONTHS[i]]}
                require(portal.benchmark_result(KIND, {**one, "periods": [typed]}, ledger, points) == native,
                        "NATIVE_04_TYPED_STATE_BEHAVIOR_CHANGED")
        reports[strategy] = {"original_replayed": baseline, **per_strategy}
        evidence[strategy] = {
            "original_net_return_pct": baseline["net_return_pct"],
            "original_market_net_return_pct": baseline["benchmarks"]["market"]["cumulative_net_return_pct"],
            "original_same_pool_status": baseline["benchmarks"][KIND],
            "archival_clock_native_status": per_strategy[ARCHIVE]["benchmarks"][KIND],
            "monthly_native_results": individual,
        }
    return reports, evidence


def main():
    seed = {
        W21 / "comparison.json": "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7",
        W21 / "MODERATOR_SAME_POOL_READBACK.json": "1d7dc00f342230134f25e4f4ce813f05c11a74b1d04b5d6c224785b7f681c779",
        W21 / "UNRESOLVED_SEATS.csv": "67a4c1bc7aadeb14fa93706210c4261b7a611f332c242b589707fde9d73657d7",
        W21 / "selected_window_seats.csv": "4d9bbcaa7fcb248a5965d3ac34b84a3c308ee73f7b8bf0b44af0aabc8bc20325",
        W22 / "RESULT.json": "9ee68e8e18458244cc02cd5cdf66b8f04131aa3f685dcd3ef39ad5ed402e27eb",
        W22 / "review.json": "a908357205c2f9464ef58a57a3ea43489442ac72cd11f4ba7eacbf9e3d598e05",
        W22 / "identities.json": "0f5b8517920c88d28abed9b36e5d64a4fbf8d40ee99efa67e2102266edb78748",
        W22 / "public_capture.json": "5012a17dab5977c4eeeb90ed0d197589d63720ba8cc58adba4fce0b3d92577f4",
        W22 / "nyse_retry.json": "2579186ea563993ee4f6818270579b87f65d0ad2569cc31bedb29d35eefac086",
        SELECTION / "wave20/run/202012-202101-202102/market_benchmark.json":
            "190648cf7a11ae02ec53ac19f57c24199f09ea4e88b6504688ad0ae3b45042a4",
        PORTAL: "aeff7e7c279c1f82dfcc9b066190f91abb9fff9791cb59e5e92c0a0ce2c97e90",
    }
    for path, digest in seed.items():
        pin({"path": str(path.relative_to(ROOT)), "sha256": digest})
    comparison = read(W21 / "comparison.json")
    w22_receipt = read(W22 / "RESULT.json")
    inputs = comparison["input_refs"]
    master_reference = w22_receipt["binding_inputs"]["security_master"]
    public = [read(W22 / file) for file in ("public_capture.json", "nyse_retry.json")]
    membership, clocks, labels = read_frozen_inputs(comparison)
    seats = get_seats(membership, clocks, labels)
    states = bind_states(seats, read(W22 / "review.json"), read(W22 / "identities.json"),
                         pin(master_reference), pin(inputs["quotes"]), public)
    archive_at = read(W21 / "MODERATOR_SAME_POOL_READBACK.json")["checked_at"]
    outcome_available = w22_receipt["completed_at"]
    original_strategies = comparison["original_strategy_reports"]
    ledger = read(pin(original_strategies["Mom12m"]["04_input_ref"]))
    market = read(SELECTION / "wave20/run/202012-202101-202102/market_benchmark.json")["benchmark_04_input"]
    license_ref = market["market"]["license_ref"]
    require(Path(license_ref).is_file(), "SOURCE_LICENSE_REFERENCE_MISSING")
    pin(inputs["contract"])
    pin(inputs["source_rights"])

    packets = {scenario: build_packet(scenario, ledger, seats, states, clocks, archive_at, outcome_available, license_ref)
               for scenario in (ARCHIVE, RECONSTRUCTED, CANDIDATE)}
    monthly = check_packets(packets, seats, comparison["periods"])
    tests = negative_controls(states, packets[CANDIDATE], seats, clocks)
    spec = spec_from_file_location("wave23_native_04", PORTAL)
    native = module_from_spec(spec)
    spec.loader.exec_module(native)
    reports, evidence = run_native(native, packets, original_strategies, market, states, monthly)

    source_pins = sorted({*seed, Path(license_ref), pin(master_reference),
                          *(pin(inputs[k]) for k in ("calendar", "eligibility", "quotes", "contract", "source_rights")),
                          *(pin(binding) for binding in comparison["selected_label_refs"].values()),
                          *(pin(binding[k]) for binding in original_strategies.values()
                            for k in ("source_book_ref", "04_input_ref", "report_ref"))})
    write("seat_states.json", states)
    write("packets.json", packets)
    write("reports_04.json", reports)
    write("verification.json", {
        "status": "ISOLATED_TEST_PASSED_FORMAL_BENCHMARK_STILL_MISSING",
        "scope": "Known original-security no-execution at eight session opens. No new fill or price evidence.",
        "source_pins": [ref(p) for p in source_pins],
        "monthly": monthly, "native_04": evidence,
        "adapter_rejections": tests, "direct_typed_slot_fields_ignored_by_04": True,
        "timing": {
            "archival_eligibility_readback_at": archive_at,
            "known_notice_analysis_completed_at": outcome_available,
            "original_project_intake_at": None,
            "reconstructed_lane": "Original frozen monthly cutoff plus one second. Historical project receipt unknown.",
        },
        "scenario_only": {
            "projected_cash_seats": sum(c["new_unopened_cash_seats"] for c in monthly),
            "baseline_unknown": sum(c["research_unknown_without_cash_overlay"] for c in monthly),
            "remaining_unknown": sum(c["research_unknown_with_cash_overlay"] for c in monthly),
            "projected_terminal_cash_is_unopened_period_sleeve_only": True,
            "prior_or_cross_month_holdings_or_broker_receipt_asserted": False,
            "formal_labels_changed": 0,
            "new_authoritative_opening_quotes": 0,
            "formal_benchmark_windows_added": 0,
        },
    })
    print("PASS: native 04 replayed both strategies and six monthly diagnostics.")
    print("PASS: 7899 frozen seat-months; 8 official no-fills; 5 conditional cash projections; 3 held exits remain unknown.")
    print("PASS: research book 68 -> 63 unknown; six adapter rejections; formal benchmark and all frozen labels preserved.")


if __name__ == "__main__":
    main()
