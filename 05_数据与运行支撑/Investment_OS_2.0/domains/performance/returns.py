"""S07-06..09. Descriptive performance of checked USD accounts.

Use the result of valuation.value_account. trusted pins digest(series) and
each supplied convention, policy, rates or benchmark packet, independently
of the request. The host authenticates the calendar, complete historical
rosters, license and sources. All rates are per-period decimal strings,
not percentage points. Fail closed on revisions, partial series, duplicate
windows and late inputs. No data access, trading or strategy verdicts.
"""
from copy import deepcopy
from decimal import Context, Decimal, localcontext
from fractions import Fraction
import re
from statistics import mean

from domains.control.contracts import VERSION, _hash, _require, _text, _time, digest
from domains.execution.admission import _fields, _pin, _scope, _units
from .valuation import _SCOPE, _decimal, _growth


_ZERO = Decimal(0)
_ONE = Decimal(1)
_CONTEXT = Context(prec=34)
_EQUAL = "eligible_universe_equal_weight"
_COMPARABLE = ("scope", "currency", "valuation_basis", "dividend_basis", "return_basis",
               "cost_policy", "benchmark_ref")


def _rate(value):
    _require(type(value) is str and re.fullmatch(r"-?(?:0|[1-9][0-9]{0,35})(?:\.[0-9]{1,60})?", value),
             "DECIMAL_RATE_REQUIRED")
    rate = Decimal(value)
    _require(rate >= -1, "RETURN_BELOW_TOTAL_LOSS")
    return rate


def _fmt(value):
    if value is None:
        return None
    return format(value.normalize(), "f") if value else "0"


def _sd(values):
    if len(values) < 2:
        return None
    if all(x == values[0] for x in values):
        return _ZERO
    center = mean(values)
    return (sum((r - center) ** 2 for r in values) / (len(values) - 1)).sqrt()


def _window(row):
    _fields(row, "start_at end_at")
    start, end = _time(row["start_at"]), _time(row["end_at"])
    _require(start < end, "INVALID_WINDOW")
    return start, end


def _check_segment(part, first, last):
    """Check the economic change against the two original valuation cuts."""
    _fields(part, "start_nav_cents end_nav_cents flow_cents fees_cents traded_cents "
            "recorded_pnl_cents missing")
    left, right = _window(part)
    opening = _units(part["start_nav_cents"], 1)
    closing = _units(part["end_nav_cents"])
    _units(part["fees_cents"])
    _units(part["traded_cents"])
    _require(type(part["flow_cents"]) is int and type(part["recorded_pnl_cents"]) is int
             and closing - part["flow_cents"] >= 0 and part["missing"] == []
             and closing - opening - part["flow_cents"] == part["recorded_pnl_cents"],
             "SEGMENT_CONFLICT")
    for point in (first, last):
        _fields(point, "as_of nav_cents fees_cents event_upper_seq snapshot_digest")
        _hash(point["snapshot_digest"])
    _require(_time(first["as_of"]) == left and _time(last["as_of"]) == right
             and _units(first["event_upper_seq"]) <= _units(last["event_upper_seq"])
             and _units(first["nav_cents"]) == opening and _units(last["nav_cents"]) == closing
             and _units(last["fees_cents"]) - _units(first["fees_cents"]) == part["fees_cents"],
             "POINT_CONFLICT")


def _read(series, trusted, as_of):
    _pin(trusted, "series", series)
    _fields(series, _SCOPE + " ledger_id event_upper_seq strategy_ids checked_at as_of source_ref "
            "source_version method status missing excluded points periods digest fee_ref "
            "manifest_digest cost_basis eligibility_ref " + " ".join(_COMPARABLE))
    _require(series["digest"] == digest({k: v for k, v in series.items() if k != "digest"}),
             "REVISED_VALUATION")
    _scope(series)
    scope = {k: _text(series[k]) for k in _SCOPE.split()}
    _require(scope["schema_version"] == VERSION and digest(scope) == series["ledger_id"],
             "LEDGER_CONFLICT")
    _units(series["event_upper_seq"])
    _hash(series["manifest_digest"])
    for key in ("source_ref", "source_version", "scope", "cost_policy", "valuation_basis", "fee_ref"):
        _text(series[key])
    ids = series["strategy_ids"]
    _require(type(ids) is list and ids and len(set(map(_text, ids))) == len(ids), "STRATEGY_SCOPE")
    missing = [key for key in ("benchmark_ref", "eligibility_ref") if series[key] is None]
    for key in ("benchmark_ref", "eligibility_ref"):
        if key not in missing:
            _text(series[key])
    _require(series["missing"] == missing and series["status"] == ("partial" if missing else "ok")
             and series.get("failure") is None, "INCOMPLETE_SERIES")
    _require(series["method"] == "time_weighted" and series["return_basis"] == "net_total_return"
             and series["dividend_basis"] == "total_return" and series["cost_basis"] ==
             "explicit_fees_in_cash", "UNSUPPORTED_SERIES_BASIS")
    _require(_time(series["as_of"]) <= _time(series["checked_at"]) <= _time(as_of), "FUTURE_SERIES")
    rows = series["periods"]
    points = series["points"]
    _require(series["excluded"] == [] and type(rows) is list and rows
             and type(points) is list and points, "INCOMPLETE_SERIES")
    point_index = 0
    values, times, factors = [], [], []
    for row in rows:
        _fields(row, "status missing net_return gross_return fees_cents traded_cents "
                "start_nav_cents end_nav_cents segments net_pnl_cents gross_pnl_cents flow_cents")
        start, end = _window(row)
        _require(not times or start == times[-1], "GAP_OR_DUPLICATE_WINDOW")
        if not times:
            times.append(start)
        times.append(end)
        _require(row["status"] == "ok" and row["missing"] == [], "INCOMPLETE_NET_RETURN")
        _units(row["fees_cents"])
        _units(row["traded_cents"])
        _units(row["start_nav_cents"], 1)
        values.append(_rate(row["net_return"]))
        _require(_rate(row["gross_return"]) >= values[-1], "INVALID_GROSS_RETURN")
        parts = row["segments"]
        _require(type(parts) is list and parts, "MISSING_SEGMENTS")
        _require(point_index + len(parts) < len(points), "MISSING_POINT")
        for part in parts:
            _check_segment(part, points[point_index], points[point_index + 1])
            point_index += 1
        net, gross = _growth(parts)
        _require(start == _time(parts[0]["start_at"]) and end == _time(parts[-1]["end_at"])
                 and row["start_nav_cents"] == parts[0]["start_nav_cents"]
                 and _units(row["end_nav_cents"]) == parts[-1]["end_nav_cents"]
                 and all(type(row[k]) is int for k in ("net_pnl_cents", "gross_pnl_cents", "flow_cents")) and
                 _decimal(net - 1) == row["net_return"] and _decimal(gross - 1) == row["gross_return"]
                 and all(sum(p[k] for p in parts) == row[k] for k in ("fees_cents", "traded_cents", "flow_cents"))
                 and sum(p["recorded_pnl_cents"] for p in parts) == row["net_pnl_cents"]
                 and row["net_pnl_cents"] + row["fees_cents"] == row["gross_pnl_cents"],
                 "PERIOD_RECONCILIATION")
        factors.append((net, gross))
    _require(times[-1] == _time(series["as_of"]) and len(points) == point_index + 1
             and points[-1]["event_upper_seq"] == series["event_upper_seq"], "PERIOD_END_CONFLICT")
    base = dict(scope, ledger_id=series["ledger_id"], event_upper_seq=series["event_upper_seq"],
                source_ref=series["source_ref"], source_version=series["source_version"],
                strategy_ids=deepcopy(series["strategy_ids"]), as_of=series["as_of"],
                scope=series["scope"], start_at=rows[0]["start_at"],
                code_version="performance/1", execution_eligible=False,
                checked_at=as_of, valuation_digest=series["digest"], count=len(rows))
    return base, values, times, factors


def _annualization(convention, trusted, times, issues):
    if convention is None:
        issues["annualization"] = "MISSING_CONVENTION"
        return None
    _pin(trusted, "convention", convention)
    _fields(convention, "source_ref source_version frequency periods_per_year min_periods "
            "calendar_ref boundaries", exact=True)
    for k in ("source_ref", "source_version", "calendar_ref"):
        _text(convention[k])
    frequency = convention["frequency"]
    _require(frequency in ("monthly", "daily", "weekly", "irregular"), "UNKNOWN_FREQUENCY")
    ppy = _units(convention["periods_per_year"], 1)
    minimum = _units(convention["min_periods"], 2)
    _require(type(convention["boundaries"]) is list, "CALENDAR_REQUIRED")
    expected = [_time(t) for t in convention["boundaries"]]
    _require(all(a < b for a, b in zip(expected, expected[1:])), "INVALID_CALENDAR")
    regular = expected == times and frequency != "irregular"
    if frequency == "monthly":
        regular &= ppy == 12 and all((b.year - a.year) * 12 + b.month - a.month == 1
                                     for a, b in zip(times, times[1:]))
    elif frequency == "weekly":
        regular &= ppy == 52 and all((b.date() - a.date()).days == 7
                                     for a, b in zip(times, times[1:]))
    elif frequency == "daily":
        # Consecutive sessions (including holidays) come from the pinned calendar.
        regular &= ppy <= 366 and all(a.date() < b.date() for a, b in zip(times, times[1:]))
    if not regular:
        issues["annualization"] = "IRREGULAR_FREQUENCY"
    elif len(times) - 1 < minimum:
        issues["annualization"] = "SHORT_SAMPLE"
    else:
        return Decimal(ppy)


def _drawdowns(rows, factors):
    opening = rows[0]["start_at"]
    peak_at = opening
    peak = wealth = gross = Fraction(1)
    worst, current, worst_episode = Fraction(0), None, None
    episodes, periods = [], []
    for row, (net_factor, gross_factor) in zip(rows, factors):
        at = row["end_at"]
        wealth *= net_factor
        gross *= gross_factor
        if wealth >= peak:
            if current is not None:
                current["recovered_at"] = at
                current = None
            peak, peak_at = wealth, at
        decline = wealth / peak - 1
        if decline < 0:
            if current is None:
                current = dict(peak_at=peak_at, trough_at=at, recovered_at=None, drawdown=_decimal(decline))
                trough = wealth
                episodes.append(current)
            if wealth < trough:
                trough = wealth
                current.update(trough_at=at, drawdown=_decimal(decline))
            if decline < worst:
                worst, worst_episode = decline, current
        periods.append(dict(start_at=row["start_at"], end_at=at, net_return=row["net_return"],
                            gross_return=row["gross_return"], cumulative_net_return=_decimal(wealth - 1),
                            wealth=_decimal(wealth), peak=_decimal(peak), peak_at=peak_at, drawdown=_decimal(decline)))
    return dict(periods=periods, observation_start=opening, earlier_peak_known=False,
                cumulative_net_return=_decimal(wealth - 1), cumulative_gross_return=_decimal(gross - 1),
                max_drawdown=_decimal(worst), max_drawdown_interval=deepcopy(worst_episode),
                episodes=episodes, unrecovered=current is not None)


def _warning(policy, trusted, series, metrics, issues):
    if policy is None:
        issues["warning"] = "MISSING_EFFECTIVE_LIMIT"
        return None
    _pin(trusted, "policy", policy)
    _fields(policy, "account_id mode currency config_id status confirmation_ref source_ref "
            "available_at effective_at expires_at account_limits")
    _text(policy["confirmation_ref"])
    _text(policy["source_ref"])
    end = _time(series["as_of"])
    _require(_scope(policy) == _scope(series) and policy["config_id"] == series["config_id"] and
             policy["status"] == "effective" and policy.get("failure") is None
             and _time(policy["available_at"]) <= end
             and _time(policy["effective_at"]) <= end < _time(policy["expires_at"]), "INACTIVE_LIMIT")
    if "confirmed_at" in policy:
        _require(_time(policy["confirmed_at"]) <= min(_time(policy["effective_at"]),
                 _time(policy["available_at"])), "LATE_CONFIRMATION")
    _fields(policy["account_limits"], "max_drawdown_bps")
    limit = _units(policy["account_limits"]["max_drawdown_bps"])
    _require(limit <= 10000, "INVALID_DRAWDOWN_LIMIT")
    current = Decimal(metrics["periods"][-1]["drawdown"])
    return dict(source_ref=policy["source_ref"], max_drawdown_bps=limit,
                breached_at_end=-current * 10000 >= limit)


def _risk(values, times, rates, trusted, as_of, ppy, issues):
    sd = _sd(values)
    result = dict(period_volatility=_fmt(sd), annualized_volatility=None,
                  sharpe=None, sortino=None, rate_count=0)
    if sd is None:
        issues["volatility"] = "INSUFFICIENT_SAMPLE"
    elif ppy is not None:
        result["annualized_volatility"] = _fmt(sd * ppy.sqrt())
    if rates is None:
        issues["sharpe"] = issues["sortino"] = "MISSING_RISK_FREE_RATE"
        return result
    _pin(trusted, "rates", rates)
    _fields(rates, "currency source_ref source_version periods", exact=True)
    _text(rates["source_ref"])
    _text(rates["source_version"])
    records = rates["periods"]
    _require(rates["currency"] == "USD" and type(records) is list, "RATE_BASIS")
    if len(records) != len(values):
        issues["sharpe"] = issues["sortino"] = "RATE_COVERAGE"
        return result
    excess = []
    for i, row in enumerate(records):
        _fields(row, "start_at end_at available_at risk_free_return", exact=True)
        _require(_window(row) == (times[i], times[i + 1]), "RATE_WINDOW_CONFLICT")
        _require(_time(row["available_at"]) <= _time(as_of), "FUTURE_RATE")
        excess.append(values[i] - _rate(row["risk_free_return"]))
    result["rate_count"] = len(excess)
    vol = _sd(excess)
    downside = (sum(min(x, _ZERO) ** 2 for x in excess) / len(excess)).sqrt()
    for name, divisor in (("sharpe", vol), ("sortino", downside)):
        if sd is None:
            issues[name] = "INSUFFICIENT_SAMPLE"
        elif not divisor:
            issues[name] = "ZERO_EXCESS_VOLATILITY" if name == "sharpe" else "ZERO_DOWNSIDE"
        elif ppy is None:
            issues[name] = issues["annualization"]
        else:
            result[name] = _fmt(mean(excess) / divisor * ppy.sqrt())
    return result


def analyze_returns(series, *, convention, trusted, as_of, rates=None, policy=None):
    """S07-06..08. Geometric annualization, sample volatility, annual ratios.

    convention supplies calendar boundaries including opening, frequency,
    periods_per_year and min_periods. Rates are same-window USD risk-free
    simple returns. Sharpe uses sample excess SD, Sortino full-sample RMS
    downside. Calmar uses the absolute window drawdown. Scaling assumes
    uncorrelated observations. The optional limit is only for the end date.
    """
    base, values, times, factors = _read(series, trusted, as_of)
    issues = {}
    with localcontext(_CONTEXT):
        ppy = _annualization(convention, trusted, times, issues)
        metrics = _drawdowns(series["periods"], factors)
        warning = _warning(policy, trusted, series, metrics, issues)
        risk = _risk(values, times, rates, trusted, as_of, ppy, issues)
        annual = calmar = None
        if ppy is not None:
            annual = (1 + Decimal(metrics["cumulative_net_return"])) ** (ppy / len(values)) - 1
            decline = abs(Decimal(metrics["max_drawdown"]))
            if decline:
                calmar = annual / decline
            else:
                issues["calmar"] = "ZERO_DRAWDOWN"
        else:
            issues["calmar"] = issues["annualization"]
        wins, losses = [x for x in values if x > 0], [-x for x in values if x < 0]
        payoff = mean(wins) / mean(losses) if wins and losses else None
        if payoff is None:
            issues["payoff_ratio"] = "MISSING_WINS_OR_LOSSES"
        turnover = sum(Decimal(p["traded_cents"]) / p["start_nav_cents"] for p in series["periods"])
        result = dict(base, **metrics, **risk, annualized_return=_fmt(annual), calmar=_fmt(calmar),
                      warning=warning, win_rate=_fmt(Decimal(len(wins)) / len(values)),
                      payoff_ratio=_fmt(payoff), gross_traded_over_start_nav_sum=_fmt(turnover),
                      fees_cents=sum(p["fees_cents"] for p in series["periods"]),
                      convention=deepcopy(convention), method="geometric_sample_sd",
                      pins={k: trusted[k] for k, x in (("policy", policy), ("rates", rates),
                            ("convention", convention)) if x is not None},
                      status="partial" if issues else "ok", issues=issues)
    return {**result, "digest": digest(result)}


def _equal_weight(row, start, eligibility_ref):
    eligibility = row.get("eligibility")
    if not eligibility_ref or not eligibility:
        return None, dict(reason="MISSING_ELIGIBILITY")
    _fields(eligibility, "snapshot_id eligibility_ref complete as_of available_at members", exact=True)
    ref = _text(eligibility["snapshot_id"])
    _require(eligibility["eligibility_ref"] == eligibility_ref, "ELIGIBILITY_REVISION")
    _require(_time(eligibility["as_of"]) <= _time(eligibility["available_at"]) <= start,
             "ELIGIBILITY_NOT_POINT_IN_TIME")
    members = eligibility["members"]
    _require(type(members) is list and len(set(map(_text, members))) == len(members), "DUPLICATE_MEMBER")
    detail = dict(eligibility_snapshot_id=ref, members=members.copy(), member_count=len(members))
    if eligibility["complete"] is not True or not members:
        return None, dict(detail, reason="UNVERIFIED_COVERAGE")
    returns = row.get("member_returns")
    _require(type(returns) is dict and returns.keys() <= set(members), "INELIGIBLE_OR_MISSING_RETURNS")
    values, missing, exits = [], [], []
    for instrument in members:
        record = returns.get(instrument)
        if record is None:
            missing.append(instrument)
            continue
        _fields(record, "gross_return delisted exit_ref", exact=True)
        _require(type(record["delisted"]) is bool, "EXIT_STATUS_UNKNOWN")
        if record["delisted"]:
            exits.append(instrument)
            if not record["exit_ref"]:
                missing.append(instrument)
                continue
            _text(record["exit_ref"])
        if record["gross_return"] is None:
            missing.append(instrument)
        else:
            values.append(_rate(record["gross_return"]))
    detail.update(delisted=exits, missing_members=missing)
    if missing:
        return None, dict(detail, reason="MEMBER_OR_EXIT_MISSING")
    return mean(values), detail


def compare_benchmark(series, benchmark, *, kind, trusted, as_of):
    """S07-09. Compare one permitted market or historical equal-weight packet.

    Each period has gross_return (market) or eligibility and member_returns
    keyed by permanent ID (pool), and its own cost_fraction. Member returns
    include dividends and any delisting proceeds. No survivor reweighting.
    Tracking error is sample SD of same-period arithmetic active returns.
    """
    _require(kind in ("market", _EQUAL), "INVALID_BENCHMARK_KIND")
    base, values, times, factors = _read(series, trusted, as_of)
    base.update(kind=kind, scope=series["scope"], cumulative_excess=None, tracking_error=None)
    if benchmark is None:
        return dict(base, status="missing", reason="MISSING_BENCHMARK")
    pin = _pin(trusted, "benchmark", benchmark)
    _fields(benchmark, "kind benchmark_id periods " + " ".join(_COMPARABLE))
    _require(benchmark.get("status", "ok") == "ok" and benchmark.get("failure") is None,
             "BENCHMARK_SOURCE_FAILURE")
    for key in ("run_id", "account_id", "config_id", "mode", "position_id", "ledger_id"):
        _require(key not in benchmark or benchmark[key] == series[key], "BENCHMARK_SCOPE_CONFLICT")
    if "as_of" in benchmark:
        _require(_time(benchmark["as_of"]) == times[-1], "BENCHMARK_CUTOFF")
    if "available_at" in benchmark:
        _require(times[-1] <= _time(benchmark["available_at"]) <= _time(as_of), "BENCHMARK_TIME")
    base.update(benchmark_digest=pin, benchmark_id=_text(benchmark["benchmark_id"]))
    if not series["benchmark_ref"]:
        return dict(base, status="limited", reason="MISSING_BENCHMARK_REF")
    mismatch = [k for k in _COMPARABLE if benchmark[k] != series[k]]
    if benchmark["kind"] != kind or (kind == "market" and benchmark["benchmark_id"] != "NASDAQ_COMPOSITE_TR"):
        mismatch.append("benchmark")
    if mismatch:
        return dict(base, status="not_comparable", reason="BASIS_MISMATCH", fields=mismatch)
    for k in ("source_ref", "source_version", "license_ref"):
        if not benchmark.get(k) or benchmark.get("permitted") is not True:
            return dict(base, status="limited", reason="UNVERIFIED_BENCHMARK_SOURCE_OR_LICENSE")
        base[k if k == "license_ref" else "benchmark_" + k] = _text(benchmark[k])
    periods = benchmark["periods"]
    _require(type(periods) is list, "MISSING_BENCHMARK_PERIODS")
    windows = [_window(row) for row in periods]
    _require(len(set(windows)) == len(windows), "DUPLICATE_BENCHMARK_WINDOW")
    if windows != list(zip(times, times[1:])):
        return dict(base, status="not_comparable", reason="WINDOW_MISMATCH")
    with localcontext(_CONTEXT):
        portfolio, index = Fraction(1), _ONE
        active, comparisons, rosters = [], [], {}
        for i, row in enumerate(periods):
            start, end = windows[i]
            _fields(row, "available_at")
            _require(end <= _time(row["available_at"]) <= _time(as_of), "BENCHMARK_TIME")
            _require(row.get("status", "ok") == "ok" and row.get("failure") is None,
                     "BENCHMARK_SOURCE_FAILURE")
            if "available_at" in benchmark:
                _require(_time(row["available_at"]) <= _time(benchmark["available_at"]), "BENCHMARK_TIME")
            detail = {}
            if kind == _EQUAL:
                gross, detail = _equal_weight(row, start, series["eligibility_ref"])
                if gross is None:
                    return dict(base, **detail, status="limited", period_end=row["end_at"])
                key = detail["eligibility_snapshot_id"]
                fingerprint = digest(row["eligibility"])
                _require(rosters.setdefault(key, fingerprint) == fingerprint, "ELIGIBILITY_REVISION")
            elif row.get("gross_return") is None:
                return dict(base, status="limited", period_end=row["end_at"], reason="MARKET_RETURN_MISSING")
            else:
                gross = _rate(row["gross_return"])
            if row.get("cost_fraction") is None:
                return dict(base, status="limited", period_end=row["end_at"], reason="MISSING_COST")
            cost = _rate(row["cost_fraction"])
            net = gross - cost
            _require(cost >= 0 and net >= -1, "INVALID_COST_OR_NET_RETURN")
            portfolio *= factors[i][0]
            index *= 1 + net
            active.append(values[i] - net)
            comparisons.append(dict(detail, start_at=row["start_at"], end_at=row["end_at"],
                                    gross_return=_fmt(gross), cost_fraction=_fmt(cost),
                                    net_return=_fmt(net), portfolio_net_return=_fmt(values[i]),
                                    portfolio_fees_cents=series["periods"][i]["fees_cents"],
                                    active_return=_fmt(active[-1])))
        base.update(status="comparable", periods=comparisons,
                    cumulative_excess=_fmt(Decimal(_decimal(portfolio)) - index),
                    cumulative_benchmark_return=_fmt(index - 1), tracking_error=_fmt(_sd(active)),
                    tracking_error_reason="INSUFFICIENT_SAMPLE" if len(active) < 2 else None)
    return {**base, "digest": digest(base)}
