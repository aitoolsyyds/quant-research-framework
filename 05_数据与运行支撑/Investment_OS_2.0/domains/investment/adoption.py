"""S01-12/13 research registry. The host owns the SQLite transaction and clocks.

resolve(kind, ref, *, as_of, read_at) is a trusted read-only adapter. It verifies
the immutable source version, provenance and current access, and returns its
source_ref and available_at with the fields used below. None means unavailable.
Receipt queries expose registry metadata to its trusted owner, never source
documents or authority to adopt policy. No entry point executes an experiment.
"""
import json
import re
from decimal import Decimal

from domains.control.tasks import _stamp
from domains.investment.policy import _within_policy_window, checked_reference


ARMS = ("value", "short_term", "combined")
BASIS = ("start", "end", "benchmark_ref", "universe_ref", "currency", "risk_ref",
         "data_ref", "method_ref", "cost_bps")
SCOPE = ("market", "horizon", "data_ref", "objective")
CHECKS = ("calculation", "selection", "after_cost", "incremental")


def _text(value):
    return type(value) is str and bool(value) and value.strip() == value


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _clocks(as_of, read_at):
    cutoff, actual = _stamp(as_of), _stamp(read_at)
    _require(cutoff <= actual, "future knowledge cutoff")
    return cutoff, actual


def _source(resolve, kind, ref, cutoff, actual):
    _require(_text(ref), "missing versioned source reference")
    row = resolve(kind, ref, as_of=cutoff, read_at=actual)
    if row is None:
        return None
    _require(row.get("source_ref") == ref, "source reference mismatch")
    return row if _stamp(row["available_at"]) <= cutoff else None


def install(db):
    db.execute("""CREATE TABLE IF NOT EXISTS inv_adoption_records (
        kind TEXT NOT NULL, id TEXT NOT NULL, parent TEXT NOT NULL,
        as_of TEXT NOT NULL, recorded_at TEXT NOT NULL, body TEXT NOT NULL,
        PRIMARY KEY(kind,id))""")


def _save(db, kind, key, parent, cutoff, actual, body):
    _require(db.in_transaction and _text(key), "caller transaction and record ID required")
    raw = _json(body)
    db.execute("""INSERT INTO inv_adoption_records VALUES (?,?,?,?,?,?)
                  ON CONFLICT(kind,id) DO NOTHING""", (kind, key, parent, cutoff, actual, raw))
    stored = db.execute("SELECT as_of,recorded_at,body FROM inv_adoption_records WHERE kind=? AND id=?",
                        (kind, key)).fetchone()
    _require(stored[0] == cutoff and stored[1] <= actual and stored[2] == raw,
             "immutable record conflict")
    return dict(body, as_of=cutoff, recorded_at=stored[1])


def _read(db, kind, key, cutoff):
    row = db.execute("""SELECT body,as_of,recorded_at FROM inv_adoption_records
                        WHERE kind=? AND id=? AND recorded_at<=?""", (kind, key, cutoff)).fetchone()
    if row:
        return dict(json.loads(row[0]), as_of=row[1], recorded_at=row[2])
    return None


def _readable(item, actual, resolve):
    if item:
        for kind, ref in item["sources"]:
            if _source(resolve, kind, ref, item["as_of"], actual) is None:
                raise PermissionError("registered evidence unavailable at actual read")
    return item


def _basis(values):
    _require(isinstance(values, dict) and set(values) == set(BASIS), "incomplete comparison basis")
    basis = dict(values)
    for name in ("start", "end"):
        basis[name] = _stamp(basis[name])
    _require(basis["start"] < basis["end"] and all(_text(basis[k]) for k in BASIS[2:-1]),
             "invalid window or comparison basis")
    costs = basis["cost_bps"]
    _require(isinstance(costs, dict) and costs, "missing cost model")
    for component, value in costs.items():
        _require(_text(component) and type(value) is str and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value),
                 "expected nonnegative fixed-point basis points by component")
    return basis


def freeze_comparison(db, comparison_id, *, policy_ref, rules, basis, as_of, read_at, resolve):
    cutoff, actual = _clocks(as_of, read_at)
    policy = _source(resolve, "policy", policy_ref, cutoff, actual)
    _require(policy and policy.get("status") == "effective", "effective policy required")
    _require(isinstance(rules, dict) and len(rules) >= 2 and set(rules) <= set(ARMS)
             and all(map(_text, rules.values())), "expected candidate paths and rule versions")
    body = dict(comparison_id=comparison_id, policy_ref=policy_ref, sources=[["policy", policy_ref]], rules=dict(rules), basis=_basis(basis))
    _require(db.in_transaction, "caller transaction and record ID required")
    db.execute("SAVEPOINT freeze_policy")
    try:
        # A retry keeps its original registration clock. _save still rejects
        # any difference in the frozen record or in its requested cutoff.
        prior = _read(db, "configuration", comparison_id, actual)
        registered = prior["recorded_at"] if prior else actual
        verified = checked_reference(db, policy, version=policy_ref, as_of=cutoff,
                                     read_at=registered, require_current=True)
        _require(verified, "effective policy required")
        stored = _save(db, "configuration", comparison_id, comparison_id, cutoff, actual, body)
        _require(checked_reference(db, policy, version=policy_ref, as_of=cutoff,
                                   read_at=stored["recorded_at"], require_current=True) == verified,
                 "effective policy required")
    except BaseException:
        db.execute("ROLLBACK TO freeze_policy")
        raise
    finally:
        db.execute("RELEASE freeze_policy")
    return stored


def _basis_gaps(expected, observed):
    if not isinstance(observed, dict):
        return ["missing_comparison_basis"]
    gaps = ["unexpected_basis." + key for key in sorted(observed.keys() - set(BASIS))]
    for field in BASIS:
        value = observed.get(field)
        if field in ("start", "end") and value is not None:
            value = _stamp(value)
        if field != "cost_bps":
            if value != expected[field]:
                gaps.append(field)
            continue
        costs = value if isinstance(value, dict) else {}
        for key in sorted(costs.keys() | expected[field].keys()):
            amount = costs.get(key)
            if (key not in expected[field] or type(amount) is not str
                    or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", amount)
                    or Decimal(amount) != Decimal(expected[field][key])):
                gaps.append("cost_bps." + key)
    return gaps


def record_attempt(db, comparison_id, attempt_ref, *, as_of, read_at, resolve):
    """Import an existing trial, including failed trials and partial cost models."""
    cutoff, actual = _clocks(as_of, read_at)
    config = _readable(_read(db, "configuration", comparison_id, cutoff), actual, resolve)
    _require(config, "unknown frozen comparison")
    trial = _source(resolve, "comparison_attempt", attempt_ref, cutoff, actual)
    _require(trial and trial.get("comparison_id") == comparison_id, "attempt binding mismatch")
    arm = trial.get("arm")
    _require(arm in config["rules"] and trial.get("outcome") in ("completed", "failed", "incomplete"),
             "unknown candidate or outcome")
    limitations = trial.get("limitations")
    _require(isinstance(limitations, list) and all(map(_text, limitations)), "expected trial limitations")
    observed = trial.get("basis")
    gaps = _basis_gaps(config["basis"], observed)
    if isinstance(observed, dict):
        costs = observed.get("cost_bps", {})
        _require(isinstance(costs, dict) and all(_text(k) and type(v) is str
                 and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", v) for k, v in costs.items()),
                 "trial costs require fixed-point strings")
        _require(all(_text(v) for k, v in observed.items() if k != "cost_bps"),
                 "trial basis fields require versioned references or text")
    else:
        _require(observed is None, "invalid trial basis")
    if trial.get("rule_version") != config["rules"][arm]:
        gaps.append("rule_version")
    if "policy_ref" in trial and trial["policy_ref"] != config["policy_ref"]:
        gaps.append("policy_ref")
    started = _stamp(trial["started_at"])
    if not config["recorded_at"] <= started <= _stamp(trial["available_at"]):
        gaps.append("trial_timing")
    if trial["outcome"] != "completed":
        gaps.append(trial["outcome"])
    sources = [["comparison_attempt", attempt_ref]]
    result_ref = trial.get("result_ref")
    _require(result_ref is None or _text(result_ref), "invalid result reference")
    result = _source(resolve, "comparison_result", result_ref, cutoff, actual) if result_ref else None
    if result is None:
        gaps.append("missing_result")
    else:
        sources.append(["comparison_result", result_ref])
        if (result.get("attempt_ref") != attempt_ref or result.get("comparison_id") != comparison_id
                or result.get("policy_ref", config["policy_ref"]) != config["policy_ref"]
                or any(result[k] != trial.get(k) for k in ("arm", "rule_version", "outcome") if k in result)):
            gaps.append("result_binding")
        result_at = _stamp(result["available_at"])
        if result_at < started:
            gaps.append("result_predates_trial")
        if result_at < config["basis"]["end"]:
            gaps.append("incomplete_window")
        for gap in _basis_gaps(config["basis"], result.get("basis")):
            if gap not in gaps:
                gaps.append(gap)
    body = dict(attempt_ref=attempt_ref, comparison_id=comparison_id, arm=arm,
                rule_version=trial.get("rule_version"), outcome=trial["outcome"], basis=observed,
                result_ref=trial.get("result_ref"), started_at=started, gaps=gaps,
                limitations=limitations, comparable=not gaps,
                sources=sources)
    return _save(db, "attempt", attempt_ref, comparison_id, cutoff, actual, body)


def comparison_history(db, comparison_id, *, as_of, read_at, resolve):
    cutoff, actual = _clocks(as_of, read_at)
    config = _readable(_read(db, "configuration", comparison_id, cutoff), actual, resolve)
    if not config:
        return None
    rows = db.execute("""SELECT id FROM inv_adoption_records WHERE kind='attempt' AND parent=?
                         AND recorded_at<=? ORDER BY recorded_at,id""", (comparison_id, cutoff))
    attempts = [_readable(_read(db, "attempt", key, cutoff), actual, resolve) for (key,) in rows]
    return dict(configuration=config, attempts=attempts)


def pair_attempts(db, comparison_id, left_ref, right_ref, *, as_of, read_at, resolve):
    cutoff, actual = _clocks(as_of, read_at)
    trials = [_read(db, "attempt", ref, cutoff) for ref in (left_ref, right_ref)]
    _require(all(t and t["comparison_id"] == comparison_id for t in trials), "unknown comparison attempt")
    _readable(_read(db, "configuration", comparison_id, cutoff), actual, resolve)
    for trial in trials:
        _readable(trial, actual, resolve)
    gaps = [dict(attempt_ref=t["attempt_ref"], reason=gap) for t in trials for gap in t["gaps"]]
    if trials[0]["arm"] == trials[1]["arm"]:
        gaps.append(dict(reason="same_candidate"))
    if trials[0]["result_ref"] and trials[0]["result_ref"] == trials[1]["result_ref"]:
        gaps.append(dict(reason="same_result"))
    return dict(comparison_id=comparison_id, status="not_comparable" if gaps else "comparable", gaps=gaps,
                pair=None if gaps else [dict(attempt_ref=t["attempt_ref"], result_ref=t["result_ref"],
                                             arm=t["arm"], limitations=t["limitations"]) for t in trials])


def assess_factor(db, assessment_id, *, policy_ref, report_ref, validation_ref=None,
                  as_of, read_at, resolve):
    """Assess an existing F03-06 result against a versioned rule. Suggestions only.

    The validation adapter supplies a complete frozen attempt manifest (failures
    included), the independent holdout status and the four measured outcomes.
    The plan adapter supplies the predeclared criteria and incremental baseline.
    """
    cutoff, actual = _clocks(as_of, read_at)
    policy = _source(resolve, "policy", policy_ref, cutoff, actual)
    report = _source(resolve, "factor_report", report_ref, cutoff, actual)
    validation = (_source(resolve, "factor_validation", validation_ref, cutoff, actual)
                  if validation_ref is not None else None)
    gaps = []
    # A separately versioned external research rubric is not a local planning draft.
    local = re.fullmatch("[0-9a-f]{64}", policy_ref) or (policy and (
        "portfolio_id" in policy or str(policy.get("source", "")).startswith("policy/")))
    if (not policy or policy.get("status") != "effective" or not _within_policy_window(policy, cutoff)
            or local and not checked_reference(db, policy, version=policy_ref, as_of=cutoff,
                                               read_at=actual, require_current=True)):
        gaps.append("missing_effective_policy")
    rule = (policy or {}).get("rule") or {}
    if rule.get("market") != "nasdaq_common_stock":
        gaps.append("outside_current_market")
    if not report:
        gaps.append("missing_report")
    if not validation:
        gaps.append("missing_independent_validation")
    report = report or {}
    validation = validation or {}
    plan_ref = validation.get("plan_ref")
    plan = (_source(resolve, "factor_plan", plan_ref, cutoff, actual) if _text(plan_ref) else None) or {}
    sources = [[kind, row["source_ref"]] for kind, row in (
        ("policy", policy), ("factor_report", report), ("factor_validation", validation),
        ("factor_plan", plan)) if row]
    for field in (*SCOPE, "rule_version", "factor_version"):
        target = rule.get(field)
        if not _text(target) or any(src.get(field) != target for src in (report, validation, plan)):
            gaps.append(field)
    if validation.get("report_ref") != report_ref or not validation_ref or validation_ref == report_ref:
        gaps.append("validation_binding")
    if (not _text(report.get("run_ref")) or not _text(validation.get("run_ref"))
            or report.get("run_ref") == validation.get("run_ref")):
        gaps.append("independent_run")
    cost_model = rule.get("cost_model_ref")
    if (not _text(cost_model) or validation.get("cost_model_ref") != cost_model
            or any(src["cost_model_ref"] != cost_model for src in (report, plan) if "cost_model_ref" in src)):
        gaps.append("cost_model")
    if validation.get("holdout") != "independent_untouched":
        gaps.append("holdout")
    if (not plan or not _text(plan.get("criteria_ref")) or not _text(plan.get("baseline_ref"))
            or validation.get("criteria_ref") != plan.get("criteria_ref")
            or validation.get("baseline_ref") != plan.get("baseline_ref")):
        gaps.append("predeclared_criteria_or_baseline")
    started = validation.get("started_at")
    if (not started or not plan or not _stamp(plan["available_at"]) < _stamp(started)
            <= _stamp(validation["available_at"])):
        gaps.append("validation_timing")
    if report and validation and _stamp(report["available_at"]) > _stamp(started or validation["available_at"]):
        gaps.append("report_postdates_validation")
    trials = validation.get("attempts")
    if (not isinstance(trials, dict) or not trials or not all(map(_text, trials))
            or any(v not in ("completed", "failed", "incomplete") for v in trials.values())
            or trials.get(validation.get("evaluated_attempt_ref")) != "completed"
            or validation.get("manifest_complete") is not True):
        gaps.append("attempt_manifest")
    checks = {name: validation.get(name, "unknown") for name in CHECKS}
    if checks["calculation"] == "pass" and report.get("calculation") != "pass":
        gaps.append("unverified_report_calculation")
    if any(v not in ("pass", "fail", "unknown") for v in checks.values()):
        raise ValueError("invalid validation finding")
    if gaps:
        status = "insufficient_evidence"
    elif "fail" in checks.values():
        status = "not_supported"
    elif all(v == "pass" for v in checks.values()):
        status = "supported"
    else:
        status = "insufficient_evidence"
    gaps.extend(name for name, result in checks.items() if result == "unknown")
    suggestion = {"supported": "submit_policy_change_for_user_review",
                  "not_supported": "retain_policy_and_review_failed_criteria",
                  "insufficient_evidence": "retain_policy_pending_evidence"}[status]
    body = dict(assessment_id=assessment_id, policy_ref=policy_ref, report_ref=report_ref,
                validation_ref=validation_ref, plan_ref=plan_ref, checks=checks, gaps=gaps,
                attempts=trials, sources=sources, status=status, policy_suggestion=suggestion, policy_effect="none")
    return _save(db, "assessment", assessment_id, policy_ref, cutoff, actual, body)


def assessment_at(db, assessment_id, *, as_of, read_at, resolve):
    cutoff, actual = _clocks(as_of, read_at)
    return _readable(_read(db, "assessment", assessment_id, cutoff), actual, resolve)
