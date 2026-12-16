"""S07-14..17. Review pinned inputs; no publication, schedule or account I/O.

See attribution for packet clocks and trusted series/packet pins. A pin covers
all nested inputs. The caller authenticates the source versions, sealed chain,
licenses, release times and completeness of the attempt and revision logs.
Each path has its own valuation. Never extrapolate a pooled return to a sleeve.
Archive and feedback functions take an independently pinned ordered list of
reports for ONE evaluation window, including superseded versions.
"""
from copy import deepcopy

from domains.control.contracts import _hash, _require, _text, _time, digest
from domains.execution.admission import _fields, _pin, _units
from .attribution import (
    _ID, _binding, _bound, _number, _result, _same_scope, _signed, _unique, _verify, _window,
)
from .returns import analyze_returns, compare_benchmark


_BENCHMARKS = ("market", "eligible_universe_equal_weight")
_STAGES = ("score", "target", "risk", "execution")


def _names(values, *, empty=False):
    _require(type(values) is list and (empty or values), "LIST_REQUIRED")
    names = {_text(v) for v in values}
    _require(len(names) == len(values), "DUPLICATE_ID")
    return names


def _input(account, packet, row, feature):
    _verify(row)
    _bound(account, row)
    _fields(row, _ID + " as_of start_at checked_at snapshot_digest feature status gaps strategy_ids")
    _require(row["feature"] == feature and row["status"] == ("partial" if row["gaps"] else "ok")
             and row.get("execution_eligible") is False and row.get("failure") is None
             and row["strategy_ids"] == account["strategy_ids"]
             and _time(row["start_at"]) == _time(account["points"][0]["as_of"])
             and _time(account["checked_at"]) <= _time(row["checked_at"]) <= _time(packet["published_at"]),
             "RESULT_BINDING_OR_TIME")
    return row


def _chain(account, packet, window, gaps):
    chain = packet["chain"]
    _require(type(chain) is dict and chain.keys() <= set(_STAGES), "UNKNOWN_STAGE")
    prior, seen, failures = None, set(), []
    fills = window["fills_by_id"]
    start = _time(window["start_at"])
    first_fill = min((_time(f["occurred_at"]) for f in fills.values()), default=_time(window["end_at"]))
    previous_time = None
    for kind in _STAGES:
        row = chain.get(kind)
        if row is None:
            gaps.append("missing:" + kind)
            prior = None
            continue
        _bound(account, row)
        _fields(row, "record_id parent_id source_ref available_at status stage")
        key = _text(row["record_id"])
        _require(key not in seen and row["stage"] == kind, "DUPLICATE_OR_WRONG_STAGE")
        seen.add(key)
        if kind == "score" or prior is not None:
            _require(row["parent_id"] == prior, "CHAIN_LINK_CONFLICT")
        prior = key
        if row.get("source_version") in (None, ""):
            gaps.append("version:" + kind)
        else:
            _text(row["source_version"])
        _text(row["source_ref"])
        when = _time(row["available_at"])
        _require((previous_time is None or previous_time <= when) and
                 when <= _time(packet["published_at"]), "CHAIN_CLOCK")
        previous_time = when
        if kind == "execution":
            _require(_time(window["end_at"]) <= when and
                     _names(row.get("fill_ids"), empty=True) == fills.keys(), "EXECUTION_COVERAGE")
        else:
            _require(when <= first_fill and (kind != "score" or when < first_fill)
                     and (kind != "risk" or start <= when), "FUTURE_DECISION")
        if row["status"] == "failed":
            failures.append(dict(stage=kind, record_id=key, reason=_text(row.get("failure"))))
            gaps.append("failure:" + kind)
        else:
            _require(row["status"] == "sealed" and row.get("failure") is None, "UNSEALED_STAGE")
    return failures


def compare_strategy(account, packet, *, trusted, as_of):
    """S07-14. One frozen value, short_term or combined decision window.

    chain links score -> target -> risk -> execution by immutable record ID.
    Each stage carries its source version and closing-cut binding. benchmarks
    are the original S07-09 inputs. contributions and shortfall are S07-10/13
    receipts, with S07-11 strategies required for combined. Missing evidence
    preserves account arithmetic but prevents a complete strategy comparison.
    """
    window = _window(account, packet, trusted, as_of)
    _fields(packet, "frozen chain benchmarks")
    frozen = packet["frozen"]
    _fields(frozen, "path strategy_ids config_id frozen_at start_at end_at benchmark_ref "
            "eligibility_ref cost_policy source_ref source_version conditions")
    path = frozen["path"]
    _require(path in ("value", "short_term", "combined") and
             (path == "combined") == (len(account["strategy_ids"]) > 1)
             and _names(frozen["strategy_ids"]) == set(account["strategy_ids"]), "PATH_CONFLICT")
    _text(frozen["source_ref"])
    _text(frozen["source_version"])
    _names(frozen["conditions"])
    _require(_time(frozen["frozen_at"]) <= _time(frozen["start_at"]) == _time(window["start_at"])
             and _time(frozen["end_at"]) == _time(window["end_at"]), "UNFROZEN_WINDOW")
    gaps = list(account["missing"])
    for k in ("config_id", "cost_policy", "benchmark_ref", "eligibility_ref"):
        if account.get(k) is None:
            gaps.append("missing:" + k)
        else:
            _require(_text(frozen[k]) == account[k], "FROZEN_BASIS_CONFLICT")
    failures = _chain(account, packet, window, gaps)
    dependencies = {"contributions": "S07-10", "shortfall": "S07-13"}
    if packet.get("factors") is not None:
        dependencies["factors"] = "S07-12"
    if path == "combined":
        dependencies["strategies"] = "S07-11"
    elif packet.get("strategies") is not None:
        raise ValueError("POOLED_CONTRIBUTION_ON_SINGLE_PATH")
    attribution = {}
    for name, feature in dependencies.items():
        if packet.get(name) is None:
            gaps.append("missing:" + name)
            continue
        row = _input(account, packet, packet[name], feature)
        if name == "shortfall":
            _require(row.get("fill_ids") == sorted(window["fills_by_id"])
                     and row.get("nav_adjustment_cents") == 0, "SHORTFALL_CONFLICT")
        elif name == "factors":
            _require(row.get("net_return") == window["net_return"] and row.get("causal") is False,
                     "FACTOR_ATTRIBUTION_CONFLICT")
        else:
            _require(row.get("net_pnl_cents") == window["net_pnl_cents"], "PNL_CONFLICT")
        attribution[name] = row
        if row["status"] != "ok":
            gaps.append("partial:" + name)
    raw = packet["benchmarks"]
    _require(type(raw) is dict and raw.keys() <= set(_BENCHMARKS), "BENCHMARK_KIND")
    comparisons = {}
    for kind in _BENCHMARKS:
        source = raw.get(kind)
        if source is not None:
            _fields(source, "kind")
            if "event_upper_seq" in source:
                _require(_units(source["event_upper_seq"]) == account["event_upper_seq"], "BENCHMARK_SEQUENCE")
            if "account_digest" in source:
                _require(source["account_digest"] == account["digest"], "BENCHMARK_REVISION")
        # The outer, independently pinned packet includes these exact bytes.
        pins = dict(series=trusted["series"], benchmark=digest(source))
        result = compare_benchmark(account, source, kind=kind, trusted=pins, as_of=packet["published_at"])
        comparisons[kind] = result
        if result["status"] != "comparable":
            gaps.append(kind + ":" + result["reason"])
    return _result("S07-14", account, packet, as_of, gaps, path=path, frozen=frozen, chain=packet["chain"],
                   failures=failures, attribution=attribution, benchmarks=comparisons,
                   coverage="local_only" if gaps else "complete_window",
                   net_return=window["net_return"], gross_return=window["gross_return"],
                   fees_cents=window["fees_cents"], net_pnl_cents=window["net_pnl_cents"])


def review_hypothesis(account, packet, *, trusted, as_of):
    """S07-15. Review one predeclared binary event by its observation deadline.

    decision includes the human action and rationale, including no_trade.
    A missing or late hypothesis is retrospective. A fact states whether the
    named event occurred by the deadline. Price outcome is reported separately.
    """
    window = _window(account, packet, trusted, as_of)
    _fields(packet, "decision hypothesis fact price_outcome questions")
    decision = packet["decision"]
    _fields(decision, "record_id source_ref action rationale strategy_id instrument_id decision_at")
    _same_scope(account, decision)
    for k in ("record_id", "source_ref", "rationale", "instrument_id"):
        _text(decision[k])
    start, end = _time(window["start_at"]), _time(window["end_at"])
    when = _time(decision["decision_at"])
    _require(decision["strategy_id"] in account["strategy_ids"]
             and decision["action"] in ("adopt", "override", "no_trade")
             and start <= when < end, "DECISION_SCOPE")
    _names(packet["questions"], empty=True)
    hypothesis, fact, outcome = packet["hypothesis"], packet["fact"], packet["price_outcome"]
    gaps, finding, prospective = [], "insufficient_evidence", False
    cutoff = _time(packet["published_at"])
    if hypothesis is not None:
        _fields(hypothesis, "hypothesis_id source_ref source_version instrument_id recorded_at "
                "available_at event expected observe_until")
        _same_scope(account, hypothesis)
        for k in ("hypothesis_id", "source_ref", "source_version", "event"):
            _text(hypothesis[k])
        deadline = _time(hypothesis["observe_until"])
        _require(type(hypothesis["expected"]) is bool and
                 hypothesis["instrument_id"] == decision["instrument_id"]
                 and _time(hypothesis["recorded_at"]) <= _time(hypothesis["available_at"]) <= cutoff
                 and when < deadline <= end, "HYPOTHESIS_BASIS")
        prospective = _time(hypothesis["available_at"]) <= when
    if not prospective:
        gaps.append("retrospective")
    if fact is not None:
        _fields(fact, "event instrument_id observed_at available_at occurred source_ref")
        _text(fact["event"])
        _text(fact["source_ref"])
        observed = _time(fact["observed_at"])
        _require(type(fact["occurred"]) is bool and fact["instrument_id"] == decision["instrument_id"]
                 and when < observed <= end and observed <= _time(fact["available_at"]) <= cutoff,
                 "FACT_TIME_OR_ID")
        if hypothesis is not None:
            _require(fact["event"] == hypothesis["event"] and observed == deadline, "FACT_WINDOW")
            if prospective:
                finding = "supported" if fact["occurred"] == hypothesis["expected"] else "unsupported"
    else:
        gaps.append("missing_fact")
    if outcome is not None:
        _fields(outcome, "instrument_id start_at end_at available_at price_return source_ref")
        _same_scope(account, outcome)
        _text(outcome["source_ref"])
        _require(outcome["instrument_id"] == decision["instrument_id"]
                 and _time(outcome["start_at"]) == when and _time(outcome["end_at"]) == end
                 <= _time(outcome["available_at"]) <= cutoff
                 and _number(outcome["price_return"]) >= -1, "OUTCOME_BASIS")
    else:
        gaps.append("missing_price_outcome")
    return _result("S07-15", account, packet, as_of, gaps, decision=decision, hypothesis=hypothesis,
                   fact=fact, price_outcome=outcome, finding=finding, retrospective=not prospective,
                   questions=packet["questions"])


def _interval(item):
    left, right = _time(item.get("start_at")), _time(item.get("end_at"))
    _require(left < right, "INVALID_INTERVAL")
    return left, right


def _sample(periods, interval):
    start, end = interval
    sample = [p for p in periods if start <= _time(p["start_at"]) and _time(p["end_at"]) <= end]
    _require(sample and _time(sample[0]["start_at"]) == start and _time(sample[-1]["end_at"]) == end,
             "UNPRICED_SUBPERIOD")
    return sum(p["net_pnl_cents"] for p in sample), sum(p["fees_cents"] for p in sample)


def _consumption(use, now):
    """A prior tuning run may differ, but its receipt must match its own review."""
    _verify(use)
    _fields(use, "decision_at purpose available_at status review feedback_id report_id "
            "source_run_id source_ledger_id consumer_run_id record_id receipt_id start_at end_at")
    review = use["review"]
    _verify(review)
    _require(use["status"] == "available" and use["purpose"] in ("tuning", "review")
             and _time(review.get("checked_at")) <= _time(use["available_at"])
             <= _time(use["decision_at"]) <= now, "FEEDBACK_CLOCK")
    for key in ("run_id", "ledger_id", "event_upper_seq", "account_digest", "snapshot_digest",
                "account_id", "config_id", "position_id", "mode", "currency"):
        _require(key in use and use[key] == review.get(key), "CONSUMPTION_CUT_CONFLICT")
    _fields(review, "start_at as_of decision")
    _fields(review["decision"], "strategy_id")
    _require(use.get("strategy_id") == review["decision"]["strategy_id"], "STRATEGY_CONFLICT")
    _units(use["event_upper_seq"])
    _hash(use["report_id"])
    _require(review.get("feature") == "S07-15" and review["start_at"] == use["start_at"]
             and review["as_of"] == use["end_at"] and use["source_ledger_id"] == use["ledger_id"]
             and use["source_run_id"] == use["run_id"] != _text(use["consumer_run_id"])
             and use["feedback_id"] == digest([use["report_id"], review["digest"], use["available_at"]])
             and use["receipt_id"] == digest([use["consumer_run_id"], _text(use["record_id"]), use["feedback_id"]]),
             "CONSUMPTION_BINDING")
    return _interval(use)


def review_sensitivity(account, packet, *, trusted, as_of):
    """S07-16. Reprice observed P&L with evidenced incremental fee and delay costs.

    plan freezes participants, holdout and trial windows/settings. attempts
    contain failures too. The host must attest untouched and log_complete
    using access_ref. consumptions includes prior tuning receipts, including
    other runs. The observed range is descriptive, not a confidence interval.
    """
    _window(account, packet, trusted, as_of)
    _fields(packet, "comparison plan attempts consumptions log_complete access_ref")
    comparison = _input(account, packet, packet["comparison"], "S07-14")
    plan = packet["plan"]
    _fields(plan, "experiment_id source_version source_ref frozen_at participants start_at end_at trials")
    for name in ("experiment_id", "source_version", "source_ref"):
        _text(plan[name])
    participants = _names(plan["participants"])
    start, end = _interval(plan)
    _sample(account["periods"], (start, end))
    now = _time(packet["published_at"])
    frozen = _time(plan["frozen_at"])
    _require(frozen <= now and type(packet["log_complete"]) is bool, "EXPERIMENT_TIME_OR_LOG")
    gaps = []
    if frozen >= start:
        gaps.append("post_hoc_split")
    if packet["log_complete"] is not True or not packet["access_ref"] or packet.get("untouched") is not True:
        gaps.append("unverified_access")
    else:
        _text(packet["access_ref"])
    if comparison["status"] != "ok":
        gaps.append("incomplete_comparison")
    if participants != set(account["strategy_ids"]):
        gaps.append("participants_changed")
    planned = _unique(plan["trials"], "trial_id")
    attempts = _unique(packet["attempts"], "trial_id")
    _require(planned, "TRIAL_PLAN_REQUIRED")
    for trial in planned.values():
        _fields(trial, "start_at end_at delay_seconds extra_fee_cents")
        _units(trial["delay_seconds"])
        _signed(trial["extra_fee_cents"])
        left, right = _interval(trial)
        _require(start <= left < right <= end, "TRIAL_OUTSIDE_HOLDOUT")
    for key in sorted(planned.keys() - attempts.keys()):
        gaps.append("missing_attempt:" + key)
    outcomes, values, stable = {}, [], True
    for key, row in attempts.items():
        _fields(row, "participants start_at end_at source_ref measured_at tuned failure "
                "delay_seconds extra_fee_cents delay_cost_cents")
        _text(row["source_ref"])
        left, right = _interval(row)
        _require(right <= _time(row["measured_at"]) <= now and type(row["tuned"]) is bool,
                 "ATTEMPT_TIME_OR_TUNING")
        if row["tuned"]:
            gaps.append("tuned:" + key)
        if _names(row["participants"]) != participants:
            gaps.append("participants_changed")
        delay, extra = _units(row["delay_seconds"]), _signed(row["extra_fee_cents"])
        preset = planned.get(key)
        if (preset is None or _interval(preset) != (left, right)
                or delay != preset["delay_seconds"] or extra != preset["extra_fee_cents"]):
            gaps.append("unplanned_or_changed:" + key)
        baseline, fees = _sample(account["periods"], (left, right))
        if row["failure"] is not None:
            _text(row["failure"])
            _require(row["delay_cost_cents"] is None, "FAILED_ATTEMPT_HAS_RESULT")
            gaps.append("failed:" + key)
            after = delta = None
        else:
            impact = _signed(row["delay_cost_cents"])
            _require(fees + extra >= 0 and (delay or impact == 0), "IMPOSSIBLE_COST_SCENARIO")
            if delay:
                _text(row.get("delay_ref"))
            delta = -extra - impact
            after = baseline + delta
            stable &= (baseline > 0) == (after > 0) and (baseline < 0) == (after < 0)
            values.append(after)
        outcomes[key] = dict(row, baseline_cents=baseline, adjusted_cents=after, delta_cents=delta)
    for use in _unique(packet["consumptions"], "receipt_id").values():
        a, b = _consumption(use, now)
        if use["purpose"] == "tuning" and a < end and start < b:
            gaps.append("feedback_used_for_tuning")
    base, _ = _sample(account["periods"], (start, end))
    return _result("S07-16", account, packet, as_of, gaps, plan=plan, attempts=outcomes,
                   comparison_digest=comparison["digest"], access_ref=packet["access_ref"],
                   attempt_count=len(attempts), consumption_ids=[r["receipt_id"] for r in packet["consumptions"]],
                   independent=not gaps, sample_role="exploratory" if gaps else "holdout",
                   baseline_cents=base, observed_range_cents=[min(values), max(values)] if values else None,
                   sign_stable=stable if values and not gaps else None,
                   uncertainty="observed_scenarios_only")


def _revision(previous, row):
    if previous is None:
        _require(row["supersedes"] is None and row["correction_reason"] is None,
                 "MISSING_PRIOR_REPORT")
        return
    _text(row["correction_reason"])
    _require(row["supersedes"] == previous["report_id"]
             and all(previous[k] == row[k] for k in (_ID + " scope strategy_ids start_at as_of").split())
             and row["event_upper_seq"] >= previous["event_upper_seq"]
             and _time(row["checked_at"]) > _time(previous["checked_at"]),
             "INVALID_REPORT_REVISION")


def _report_check(row):
    _verify(row)
    _fields(row, _ID + " feature report_id checked_at start_at as_of scope event_upper_seq "
            "strategy_ids supersedes correction_reason valuation feedback_available_at review stale "
            "feedback_id packet_digest account_digest code_version snapshot_digest")
    _require(row["feature"] == "S07-17" and row["report_id"] == digest(
        [row["packet_digest"], row["account_digest"], row["checked_at"], row["code_version"]]),
        "REPORT_ID_CONFLICT")
    account = row["valuation"]
    _verify(account)
    _bound(account, row)
    if row["review"] is not None:
        _verify(row["review"])
        _bound(account, row["review"])
        _require(row["feedback_id"] == digest([row["report_id"], row["review"]["digest"],
                                               row["feedback_available_at"]]), "FEEDBACK_REVISION")


def build_report(account, packet, *, trusted, as_of, previous=None):
    """S07-17. Create a detached report. Output is never persisted here.

    metric_inputs are the S07-06..08 convention/rates/policy records. config
    and execution_assumptions are frozen versioned snapshots. A correction
    needs the prior report and trusted['previous'] = digest(previous).
    A failed refresh records its last verified timestamp (None if never).
    """
    window = _window(account, packet, trusted, as_of)
    _fields(packet, "issues refresh_failure last_verified_at")
    _names(packet["issues"], empty=True)
    missing = [k for k in ("comparison", "metric_inputs", "config", "execution_assumptions",
                           "code_ref", "steps") if packet.get(k) is None]
    if "code_ref" not in missing:
        _text(packet["code_ref"])
    if "steps" not in missing:
        _names(packet["steps"])
    for key in ("config", "execution_assumptions"):
        if key in missing:
            continue
        record = packet[key]
        _fields(record, "source_ref source_version config_id available_at")
        _text(record["source_ref"])
        _text(record["source_version"])
        _require(record["config_id"] == account["config_id"] and
                 _time(record["available_at"]) <= _time(window["start_at"]), "CONFIG_CONFLICT")
        _same_scope(account, record)
        if key == "execution_assumptions":
            _require(record.get("price_basis") == "raw" and record.get("cost_policy") == account["cost_policy"],
                     "EXECUTION_BASIS_CONFLICT")
            _text(record.get("matching_rule"))
    metrics = None
    if "metric_inputs" not in missing:
        inputs = packet["metric_inputs"]
        _fields(inputs, "convention rates policy", exact=True)
        pins = {k: digest(v) for k, v in inputs.items() if v is not None}
        pins["series"] = trusted["series"]
        metrics = analyze_returns(account, trusted=pins, as_of=packet["published_at"], **inputs)
        _require(metrics["cumulative_net_return"] == window["net_return"]
                 and metrics["fees_cents"] == window["fees_cents"], "METRIC_CONFLICT")
        missing.extend(k for k in ("convention", "rates", "policy") if inputs[k] is None)
        if inputs["rates"] is not None and metrics["rate_count"] != len(account["periods"]):
            missing.append("rate_coverage")
    comparison = packet.get("comparison")
    differences = {}
    if comparison is not None:
        _input(account, packet, comparison, "S07-14")
        _require(comparison["net_return"] == window["net_return"]
                 and comparison["net_pnl_cents"] == window["net_pnl_cents"]
                 and comparison["fees_cents"] == window["fees_cents"], "COMPARISON_CONFLICT")
        missing.extend(comparison["gaps"])
        differences = {k: v["cumulative_excess"] for k, v in comparison["benchmarks"].items()}
    review = packet.get("review")
    release = packet.get("feedback_available_at")
    if review is not None:
        _input(account, packet, review, "S07-15")
        _require(_time(as_of) <= _time(release), "FEEDBACK_BEFORE_REPORT")
    else:
        _require(release is None, "FEEDBACK_WITHOUT_REVIEW")
    sensitivity = packet.get("sensitivity")
    if sensitivity is not None:
        _input(account, packet, sensitivity, "S07-16")
        _require(comparison and sensitivity.get("comparison_digest") == comparison["digest"],
                 "EXPERIMENT_COMPARISON_CONFLICT")
    verified = packet["last_verified_at"]
    failure = packet["refresh_failure"]
    stale = failure is not None
    if stale:
        _text(failure)
        _require(verified is None or _time(verified) < _time(as_of), "FAILURE_CLOCK")
    else:
        _require(_time(account["checked_at"]) <= _time(verified) <= _time(as_of), "VERIFICATION_CLOCK")
    if previous is not None:
        _pin(trusted, "previous", previous)
        _report_check(previous)
    _hash(account.get("manifest_digest"))
    report_id = digest([digest(packet), account["digest"], as_of, "performance/1"])
    feedback_id = digest([report_id, review["digest"], release]) if review else None
    limitations = list(packet["issues"]) + missing
    if stale:
        limitations.append("refresh_failed")
    if metrics:
        limitations.extend(k + ":" + v for k, v in metrics["issues"].items())
    report = _result("S07-17", account, packet, as_of, limitations, report_id=report_id,
                     valuation=account, config=packet.get("config"),
                     execution_assumptions=packet.get("execution_assumptions"),
                     comparison=comparison, metric_inputs=packet.get("metric_inputs"), metrics=metrics,
                     review=review, sensitivity=sensitivity,
                     curve=metrics["periods"] if metrics else None, differences=differences,
                     source_run_id=account["run_id"], source_ledger_id=account["ledger_id"],
                     nav_cents=window["end_nav_cents"], fees_cents=window["fees_cents"],
                     net_return=window["net_return"], gross_return=window["gross_return"],
                     manifest_digest=account["manifest_digest"], code_ref=packet.get("code_ref"),
                     steps=packet.get("steps"), missing=sorted(set(missing)),
                     reproducible=not missing and not stale, stale=stale,
                     last_verified_at=verified, refresh_failure=failure,
                     feedback_id=feedback_id, feedback_available_at=release,
                     supersedes=packet.get("supersedes"), correction_reason=packet.get("correction_reason"))
    _revision(previous, report)
    return report


def _history(history, trusted, at):
    _pin(trusted, "history", history)
    _require(type(history) is list and history, "MISSING_REPORT_HISTORY")
    visible, prior_time = [], None
    for row in history:
        _fields(row, "checked_at")
        checked = _time(row["checked_at"])
        _require(prior_time is None or checked > prior_time, "DUPLICATE_OR_REVERSED_HISTORY")
        prior_time = checked
        if checked > at:
            continue
        _report_check(row)
        _revision(visible[-1] if visible else None, row)
        visible.append(row)
    return visible


def read_report(history, report_id, *, trusted, as_of):
    """Read an original cut, with a separate forward pointer to its correction."""
    at = _time(as_of)
    visible = _history(history, trusted, at)
    for i, row in enumerate(visible):
        if row["report_id"] == report_id:
            if row["review"] is not None:
                _require(_time(row["feedback_available_at"]) <= at, "FEEDBACK_NOT_VISIBLE")
            successor = visible[i + 1]["report_id"] if i + 1 < len(visible) else None
            return dict(report=deepcopy(row), superseded_by=successor,
                        stale=row["stale"] or successor is not None)
    raise ValueError("REPORT_NOT_VISIBLE")


def feedback_for(history, *, trusted, decision_at, consumer_run_id, record_id, purpose):
    """Return a consumption receipt for the latest visible version, or no content.

    The host stores receipts keyed by receipt_id and rejects differing bodies
    for the same consuming record. Do not fall back to a superseded opinion.
    """
    at = _time(decision_at)
    _require(purpose in ("review", "tuning"), "UNKNOWN_PURPOSE")
    rows = _history(history, trusted, at)
    hidden = dict(status="not_yet_available", decision_at=decision_at)
    if not rows:
        return hidden
    row = rows[-1]
    if row["stale"]:
        return dict(status="stale", decision_at=decision_at)
    if row["review"] is None or _time(row["feedback_available_at"]) > at:
        return hidden
    review = row["review"]
    _require(_text(consumer_run_id) != row["run_id"], "SELF_FEEDBACK")
    receipt = dict(_binding(row["valuation"]), status="available", source_run_id=row["source_run_id"],
                   account_id=row["account_id"], config_id=row["config_id"], position_id=row["position_id"],
                   mode=row["mode"], currency=row["currency"], strategy_id=review["decision"]["strategy_id"],
                   source_ledger_id=row["ledger_id"], snapshot_digest=row["snapshot_digest"],
                   source_ref=row["source_ref"], report_id=row["report_id"], feedback_id=row["feedback_id"],
                   available_at=row["feedback_available_at"], decision_at=decision_at,
                   start_at=row["start_at"], end_at=row["as_of"], purpose=purpose,
                   consumer_run_id=consumer_run_id, record_id=_text(record_id),
                   receipt_id=digest([consumer_run_id, record_id, row["feedback_id"]]),
                   review=deepcopy(review))
    return dict(receipt, digest=digest(receipt))
