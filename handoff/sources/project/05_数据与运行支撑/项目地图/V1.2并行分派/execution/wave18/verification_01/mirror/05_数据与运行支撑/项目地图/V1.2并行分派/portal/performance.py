"""04 report calculation for immutable, single-account ledger snapshots."""
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json


SCHEMA = "04-continuous-v1"
BASIS = "net_total_return"
BENCHMARKS = ("market", "eligible_universe_equal_weight")


def require(condition, code):
    if not condition:
        raise ValueError(code)


def document(value):
    body = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return body, sha256(body.encode()).hexdigest()


def instant(value):
    require(isinstance(value, str) and "T" in value, "TIMESTAMP_REQUIRED")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(parsed.utcoffset() is not None, "TIMESTAMP_OFFSET_REQUIRED")
    return parsed.astimezone(timezone.utc)


def timestamp(value):
    return instant(value).isoformat().replace("+00:00", "Z")


def amount(value, code):
    require(isinstance(value, str), code)
    try:
        number = Decimal(value)
    except ArithmeticError as exc:
        raise ValueError(code) from exc
    require(number.is_finite(), code)
    return number


def money(value):
    return f"{value:.2f}"


def percent(value):
    return f"{value * 100:.8f}"


def benchmark_result(kind, packet, ledger, points):
    if packet is None:
        return {"status": "missing", "reason": "BENCHMARK_NOT_SUPPLIED"}
    if (packet.get("kind"), packet.get("scope"), packet.get("currency"), packet.get("return_basis"),
            packet.get("valuation_basis")) != (
            kind, ledger["scope"], ledger["currency"], BASIS, ledger["valuation_basis"]):
        return {"status": "not_comparable", "reason": "BENCHMARK_BASIS_MISMATCH"}
    provenance_keys = ("benchmark_id", "source", "version", "license_ref", "cost_policy")
    if not all(packet.get(key) for key in provenance_keys):
        return {"status": "limited", "reason": "BENCHMARK_PROVENANCE_MISSING"}
    provenance = {key: packet[key] for key in provenance_keys}
    periods = packet["periods"]
    windows = [(point["at"], next_point["at"]) for point, next_point in zip(points, points[1:])]
    actual_windows = [(timestamp(period["start_at"]), timestamp(period["end_at"])) for period in periods]
    if actual_windows != windows:
        return {"status": "not_comparable", "reason": "BENCHMARK_WINDOW_MISMATCH", **provenance}

    wealth, series, input_times = Decimal(1), [], []
    for period, (_, end) in zip(periods, windows):
        available_at = timestamp(period["available_at"])
        require(instant(available_at) >= instant(end), "BENCHMARK_AVAILABLE_BEFORE_PERIOD_END")
        if kind == "market":
            if period.get("gross_return") is None:
                return {"status": "limited", "reason": "MARKET_RETURN_MISSING", "period_end": end, **provenance}
            gross = amount(period["gross_return"], "BENCHMARK_RETURN_INVALID")
        else:
            eligibility = period["eligibility"]
            members = eligibility["members"]
            returns = period["member_gross_returns"]
            if (not eligibility.get("snapshot_id") or eligibility.get("complete") is not True or not members
                    or len(set(members)) != len(members)):
                return {"status": "limited", "reason": "ELIGIBLE_UNIVERSE_UNVERIFIED",
                        "period_end": end, **provenance}
            if not instant(eligibility["as_of"]) <= instant(eligibility["available_at"]) <= instant(period["start_at"]):
                return {"status": "not_comparable", "reason": "ELIGIBILITY_NOT_POINT_IN_TIME",
                        "period_end": end, **provenance}
            if set(returns) - set(members):
                return {"status": "not_comparable", "reason": "INELIGIBLE_MEMBER_RETURN",
                        "period_end": end, **provenance}
            missing = sorted(member for member in members if returns.get(member) is None)
            if missing:
                return {"status": "limited", "reason": "ELIGIBLE_MEMBER_RETURN_MISSING",
                        "missing_members": missing, "period_end": end, **provenance}
            member_returns = [amount(returns[member], "BENCHMARK_RETURN_INVALID") for member in members]
            require(all(value >= -1 for value in member_returns), "BENCHMARK_MEMBER_RETURN_BELOW_TOTAL_LOSS")
            gross = sum(member_returns) / len(members)
        cost = amount(period["cost_fraction"], "BENCHMARK_COST_INVALID")
        net = gross - cost
        require(cost >= 0 and net >= -1, "BENCHMARK_RETURN_OR_COST_OUT_OF_RANGE")
        input_times.append(available_at)
        wealth *= 1 + net
        series.append({"period_end": end, "net_return_pct": percent(net),
                       "gross_return_pct": percent(gross), "cost_pct": percent(cost),
                       "cumulative_net_return_pct": percent(wealth - 1)})
        if kind == "eligible_universe_equal_weight":
            series[-1]["eligibility_snapshot_id"] = eligibility["snapshot_id"]
            series[-1]["member_count"] = len(members)
    return {"status": "comparable", **provenance, "cumulative_net_return_pct": percent(wealth - 1),
            "cumulative_net_return_exact": str(wealth - 1),
            "first_input_complete_at": max(input_times, key=instant), "periods": series}


def build_report(ledger, benchmarks=None):
    require(ledger["schema"] == SCHEMA and ledger["currency"] == "USD"
            and ledger["return_basis"] == BASIS and ledger["cash_flow_policy"] == "no_external_cash_flows",
            "LEDGER_BASIS_UNSUPPORTED")
    require(ledger["publisher"] == "03" and all(ledger.get(key) for key in
            ("account_id", "scope", "valuation_basis", "cost_policy", "execution_assumptions",
             "source_ledger_id", "source_ledger_sha256")),
            "LEDGER_PROVENANCE_MISSING")
    valuations = ledger["valuations"]
    require(len(valuations) >= 2, "OPENING_AND_CLOSING_VALUATIONS_REQUIRED")
    points, input_times = [], []
    worst, peak, previous_nav = Decimal(0), None, None
    peak_at, worst_episode, current_episode = None, None, None
    opening_nav, opening_fees, previous_fees, prior_seq, prior_time = None, None, None, None, None
    for valuation in valuations:
        at, available = timestamp(valuation["as_of"]), timestamp(valuation["available_at"])
        sequence = valuation["event_upper_seq"]
        require(type(sequence) is int and sequence >= 0
                and (prior_seq is None or sequence >= prior_seq), "LEDGER_SEQUENCE_REGRESSION")
        require(prior_time is None or instant(at) > instant(prior_time), "VALUATION_TIME_NOT_INCREASING")
        require(instant(available) >= instant(at), "LEDGER_AVAILABLE_BEFORE_VALUATION")
        cash = amount(valuation["cash"], "LEDGER_CASH_INVALID")
        fees = amount(valuation["fees_to_date"], "LEDGER_FEES_INVALID")
        require(fees >= 0 and (previous_fees is None or fees >= previous_fees), "LEDGER_FEES_REGRESSION")
        nav, seen = cash, set()
        for position in valuation["positions"]:
            instrument = position["instrument_id"]
            require(instrument and instrument not in seen, "DUPLICATE_OR_EMPTY_INSTRUMENT")
            seen.add(instrument)
            quantity = amount(position["quantity"], "POSITION_QUANTITY_INVALID")
            require(quantity > 0, "POSITION_MUST_BE_OPEN_LONG")
            mark = position.get("mark")
            require(mark and mark.get("ref"), "VALUATION_MARK_MISSING")
            price = amount(mark["price"], "VALUATION_PRICE_INVALID")
            require(price >= 0, "VALUATION_PRICE_NEGATIVE")
            require(instant(mark["as_of"]) <= instant(at), "FUTURE_VALUATION_MARK")
            require(instant(mark["as_of"]) <= instant(mark["available_at"]), "MARK_AVAILABLE_BEFORE_OBSERVATION")
            input_times.append(timestamp(mark["available_at"]))
            nav += quantity * price
        require(nav >= 0 and (previous_nav is None or previous_nav > 0), "NON_POSITIVE_RETURN_DENOMINATOR")
        if not points:
            require(nav > 0, "NON_POSITIVE_OPENING_NAV")
            opening_nav, opening_fees = nav, fees
        if peak is None or nav >= peak:
            if current_episode is not None:
                current_episode["recovered_at"] = at
                current_episode = None
            peak, peak_at = nav, at
        drawdown = nav / peak - 1
        if drawdown < 0 and current_episode is None:
            current_episode = {"peak_at": peak_at, "trough_at": at, "recovered_at": None}
        if drawdown < worst:
            worst, worst_episode = drawdown, current_episode
            worst_episode["trough_at"] = at
        points.append({"at": at, "event_upper_seq": sequence, "cash": money(cash), "nav": money(nav),
                       "period_net_return_pct": percent(nav / previous_nav - 1) if points else None,
                       "cumulative_net_return_pct": percent(nav / opening_nav - 1),
                       "cumulative_fees": money(fees - opening_fees), "drawdown_pct": percent(drawdown)})
        input_times.append(available)
        previous_nav, previous_fees, prior_seq, prior_time = nav, fees, sequence, at

    net_return = previous_nav / opening_nav - 1
    baseline_results = {}
    supplied = benchmarks or {}
    require(set(supplied) <= set(BENCHMARKS), "BENCHMARK_KIND_UNKNOWN")
    for kind in BENCHMARKS:
        baseline = benchmark_result(kind, supplied.get(kind), ledger, points)
        if baseline["status"] == "comparable":
            benchmark_return = Decimal(baseline["cumulative_net_return_exact"])
            baseline["active_return_percentage_points"] = percent(net_return - benchmark_return)
            baseline["relative_wealth_return_pct"] = (
                percent((1 + net_return) / (1 + benchmark_return) - 1) if benchmark_return > -1 else None)
            input_times.append(baseline["first_input_complete_at"])
            baseline.pop("cumulative_net_return_exact")
        baseline_results[kind] = baseline
    result = {
        "report_publisher": "04", "scope": ledger["scope"], "account_id": ledger["account_id"],
        "currency": ledger["currency"], "source_ledger_id": ledger["source_ledger_id"],
        "source_ledger_sha256": ledger["source_ledger_sha256"], "ledger_snapshot_sha256": document(ledger)[1],
        "benchmark_input_sha256": document(supplied)[1], "valuation_basis": ledger["valuation_basis"],
        "return_basis": BASIS, "cost_policy": ledger["cost_policy"],
        "execution_assumptions": ledger["execution_assumptions"], "opening_nav": points[0]["nav"],
        "closing_nav": points[-1]["nav"], "net_return_pct": percent(net_return), "fees": points[-1]["cumulative_fees"],
        "max_drawdown_pct": percent(worst), "max_drawdown_interval": worst_episode,
        "underwater_at_end": current_episode is not None,
        "valuation_as_of": points[-1]["at"], "first_input_complete_at": max(input_times, key=instant),
        "event_upper_seq": points[-1]["event_upper_seq"], "valuations": points, "benchmarks": baseline_results,
        "limitations": ["no_external_cash_flows", "long_only", "USD", "drawdown_starts_at_first_valuation"],
    }
    return {"report_id": document(result)[1], **result}
