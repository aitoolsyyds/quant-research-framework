"""S08-01..05. Review existing records only. No runner, storage or permissions.

ctx is a control header plus account_id, strategy_id, config_id, mode and currency.
Use immutable, versioned source references. The host authenticates sources,
licenses, clocks and identities, keeps prior snapshots, and supplies independent
trusted[role] = digest(record) pins. Never accept pins from the request.
All output is detached JSON. Missing or conflicting required evidence raises
ValueError. A recorded failure or inconclusive finding stays in the report.
"""
from copy import deepcopy

from domains.control.contracts import VERSION, _require, _text, digest
from domains.data_support.point_in_time import _time
from domains.execution.admission import _fields, _pin, _scope, _units


_SCOPE = "account_id strategy_id config_id mode currency"
_CLOCK = "published_at available_at received_at"
_METHOD = "version producer code_version model_version"
_BASIS = ("task_id start end data_refs config_id prompt_version tool_version resource_ref "
          "scoring_ref cost_model_ref universe_ref benchmark_ref")
_CRITERIA = "min_correct min_selection_bps min_net_bps max_risk_bps max_fee_cents"


def _texts(row, names):
    for name in names.split():
        _text(row.get(name))


def _unique(items, *, empty=False):
    _require(type(items) is list and (empty or items), "LIST_REQUIRED")
    ids = set(map(_text, items))
    _require(len(items) == len(ids), "DUPLICATE_ID")
    return ids


def _context(ctx):
    _fields(ctx, "schema_version run_id source_ref as_of " + _SCOPE, exact=True)
    _scope(ctx)
    _texts(ctx, "run_id source_ref " + _SCOPE)
    _require(ctx["schema_version"] == VERSION, "SCHEMA_VERSION")
    return _time(ctx["as_of"])


def _clock(row, cutoff):
    published, available, received = (_time(row.get(k)) for k in _CLOCK.split())
    _require(published <= available <= received <= cutoff, "EVIDENCE_TIME")
    return received


def _report(ctx, kind, status, **values):
    body = dict(ctx, kind=kind, status=status, **values)
    return deepcopy(dict(body, sha256=digest(body)))


def _read(ctx, row, kind):
    cutoff = _context(ctx)
    _fields(row, "kind status as_of sha256 schema_version run_id source_ref " + _SCOPE)
    _require(row["kind"] == kind and row["schema_version"] == VERSION
             and all(ctx[k] == row[k] for k in _SCOPE.split()), "SCOPE_MISMATCH")
    _require(_time(row["as_of"]) <= cutoff, "FUTURE_REPORT")
    _require(row["sha256"] == digest({k: v for k, v in row.items() if k != "sha256"}),
             "REVISED_REPORT")


def candidate_catalog(ctx, entries):
    """Ordered revisions. entry_id stays distinct from the stable method_id.

    origin_ref and version may be absent for leads. A correction gets a new
    entry_id, replaces the previous entry and explains the change.
    """
    cutoff = _context(ctx)
    _require(type(entries) is list and entries, "EMPTY_CATALOG")
    records, latest, pending, versions = {}, {}, {}, set()
    for item in entries:
        fields = "entry_id method_id kind purpose problem replaces change_reason " + _CLOCK
        _fields(item, fields)
        _require(item.keys() <= set(fields.split()) | {"origin_ref", "version"}, "UNKNOWN_FIELD")
        _texts(item, "entry_id method_id purpose problem")
        key, method, prior = item["entry_id"], item["method_id"], item["replaces"]
        _require(item["kind"] in ("paper", "model", "software", "strategy"), "METHOD_TYPE")
        received = _clock(item, cutoff)
        _require(key not in records and prior == latest.get(method), "DUPLICATE_OR_FORK")
        if prior is not None:
            _text(item["change_reason"])
            old = records[prior]
            _require(item["kind"] == old["kind"] and _time(old["received_at"]) <= received,
                     "INVALID_PREDECESSOR")
        else:
            _require(item["change_reason"] is None, "UNBOUND_REVISION")
        gaps = [k for k in ("origin_ref", "version") if item.get(k) in (None, "")]
        for name in ("origin_ref", "version"):
            if name not in gaps:
                _text(item[name])
        if "version" not in gaps:
            identity = (method, item["version"])
            _require(identity not in versions, "DUPLICATE_VERSION")
            versions.add(identity)
        if gaps:
            pending[key] = gaps
        records[key] = dict(item, status="unverified" if gaps else "documented")
        latest[method] = key
    return _report(ctx, "catalog", "partial" if pending else "documented",
                   entries=records, latest=latest, pending=pending)


def _candidate(ctx, catalog, entry_id):
    _read(ctx, catalog, "catalog")
    entry = catalog["entries"].get(_text(entry_id))
    _require(entry and entry["status"] == "documented", "UNVERIFIED_CANDIDATE")
    _require(catalog["latest"][entry["method_id"]] == entry_id, "SUPERSEDED_CANDIDATE")
    return entry


def assess_impact(ctx, catalog, entry_id, change, dependents):
    """Forward graph, including results. [] means known leaf, missing/None unknown."""
    entry = _candidate(ctx, catalog, entry_id)
    _fields(change, "current_version difference roots interfaces license_ref fee_cents permission_ref",
            exact=True)
    _texts(change, "current_version difference")
    _require(entry["version"] != change["current_version"], "SAME_VERSION")
    pending = []
    for key in ("interfaces", "license_ref", "fee_cents", "permission_ref"):
        if change[key] is None:
            pending.append(key)
        elif key == "interfaces":
            _unique(change[key], empty=True)
        elif key == "fee_cents":
            _units(change[key])
        else:
            _text(change[key])
    _require(type(dependents) is dict, "DEPENDENCY_MAP_REQUIRED")
    todo = list(sorted(_unique(change["roots"])))
    affected, unknown = {}, []
    while todo:
        node = todo.pop()
        if node in affected:
            continue
        children = dependents.get(node)
        affected[node] = children
        if children is None:
            unknown.append(node)
        else:
            todo.extend(sorted(_unique(children, empty=True) - affected.keys()))
    return _report(ctx, "impact", "partial" if unknown or pending else "mapped",
                   candidate=entry, change=change, affected=affected, unknown=sorted(unknown),
                   pending=pending, revalidate=sorted(affected))


def _basis(basis):
    _fields(basis, _BASIS, exact=True)
    _texts(basis, _BASIS.replace("data_refs", ""))
    _unique(basis["data_refs"])
    start, end = _time(basis["start"]), _time(basis["end"])
    _require(start < end, "EMPTY_WINDOW")
    return dict(basis, start=start, end=end)


def freeze_benchmark(ctx, catalog, entry_id, plan, cases):
    """Freeze exact-match reference labels or integer values before both runs.

    Windows are [start, end). Criteria are explicit integer basis points (bps),
    counts and USD cents. References are independent, licensed observations.
    """
    entry = _candidate(ctx, catalog, entry_id)
    _fields(plan, "experiment_id hypothesis basis baseline candidate criteria holdout", exact=True)
    _texts(plan, "experiment_id hypothesis")
    _basis(plan["basis"])
    _require(plan["basis"]["config_id"] == ctx["config_id"], "CONFIG_MISMATCH")
    for arm in ("baseline", "candidate"):
        _fields(plan[arm], _METHOD, exact=True)
        _texts(plan[arm], _METHOD)
    _require(plan["baseline"]["version"] != plan["candidate"]["version"] == entry["version"],
             "METHOD_VERSION")
    holdout = plan["holdout"]
    _fields(holdout, "sample_id start end reserved_at reservation_ref", exact=True)
    _texts(holdout, "sample_id reservation_ref")
    _require(_time(holdout["reserved_at"]) <= _time(ctx["as_of"]), "FUTURE_RESERVATION")
    _require(_time(plan["basis"]["end"]) <= _time(holdout["start"]) < _time(holdout["end"]),
             "HOLDOUT_OVERLAP")
    limits = plan["criteria"]
    _fields(limits, _CRITERIA, exact=True)
    for value in limits.values():
        _units(value)
    _require(type(cases) is list and cases, "NO_CASES")
    known, disputed, categories, refs = {}, [], set(), set()
    authors = {plan[arm]["producer"] for arm in ("baseline", "candidate")}
    for case in cases:
        _fields(case, "case_id category error_type expected review reviewer source_ref license_ref "
                + _CLOCK, exact=True)
        _texts(case, "case_id reviewer source_ref license_ref")
        _clock(case, _time(ctx["as_of"]))
        key = case["case_id"]
        _require(key not in known and key not in disputed and case["source_ref"] not in refs,
                 "DUPLICATE_REFERENCE")
        refs.add(case["source_ref"])
        _require(case["reviewer"] not in authors, "SELF_REVIEW")
        _require(case["category"] in ("normal", "error"), "CASE_CATEGORY")
        if case["category"] == "error":
            _text(case["error_type"])
        else:
            _require(case["error_type"] is None, "UNEXPECTED_ERROR_TYPE")
        expected = case["expected"]
        if expected is not None and type(expected) is not int:
            _text(expected)
        if case["review"] == "disputed":
            disputed.append(key)
        else:
            _require(case["review"] == "verified" and expected is not None, "NO_REFERENCE")
            known[key] = expected
            categories.add(case["category"])
    _require(categories == {"normal", "error"} and 0 < limits["min_correct"] <= len(known),
             "INADEQUATE_KNOWN_CASES")
    return _report(ctx, "benchmark", "frozen", candidate=entry, plan=plan, cases=cases,
                   scoring="exact_match", known=known, disputed=disputed)


def _score(benchmark, run, arm, cutoff):
    _fields(run, "run_id source_ref benchmark_digest method basis started_at outcomes failure "
            + _CLOCK, exact=True)
    _texts(run, "run_id source_ref")
    _require(run["benchmark_digest"] == benchmark["sha256"], "BENCHMARK_REVISION")
    _clock(run, cutoff)
    started = _time(run["started_at"])
    _require(_time(benchmark["as_of"]) < started <= _time(run["published_at"]), "RUN_TIMING")
    _fields(run["method"], _METHOD, exact=True)
    _texts(run["method"], _METHOD)
    observed = _basis(run["basis"])
    _require(observed["end"] <= started, "FUTURE_SAMPLE")
    plan = benchmark["plan"]
    gaps = [k for k, v in _basis(plan["basis"]).items() if observed[k] != v]
    gaps += [k for k, v in plan[arm].items() if run["method"][k] != v]
    actual = {}
    _require(type(run["outcomes"]) is list, "MISSING_OUTCOMES")
    cases = benchmark["known"].keys() | set(benchmark["disputed"])
    for row in run["outcomes"]:
        _fields(row, "case_id observed reason", exact=True)
        key = _text(row["case_id"])
        _require(key in cases and key not in actual, "CASE_SET_CONFLICT")
        _text(row["reason"])
        if type(row["observed"]) is not int:
            _text(row["observed"])
        actual[key] = row
    if run["failure"] is not None:
        _text(run["failure"])
        gaps.append("failed_run")
    if actual.keys() != cases:
        gaps.append("missing_cases")
    errors = [key for key, expected in benchmark["known"].items()
              if key in actual and actual[key]["observed"] != expected]
    n = len(benchmark["known"])
    correct = n - len(errors) if not gaps else None
    return dict(run=run, actual=actual, gaps=gaps, errors=errors, known_count=n, correct=correct,
                accuracy=correct / n if correct is not None else None)


def score_baseline(ctx, benchmark, run):
    """Check a supplied baseline receipt. Never invoke the method."""
    _read(ctx, benchmark, "benchmark")
    score = _score(benchmark, run, "baseline", _time(ctx["as_of"]))
    return _report(ctx, "baseline", "incomplete" if score["gaps"] else "scored",
                   benchmark=benchmark, score=score)


def compare_methods(ctx, baseline, run):
    """Retain failed runs and differences. Only compare identical frozen inputs."""
    _read(ctx, baseline, "baseline")
    benchmark, left = baseline["benchmark"], baseline["score"]
    _read(ctx, benchmark, "benchmark")
    right = _score(benchmark, run, "candidate", _time(ctx["as_of"]))
    for name in ("run_id", "source_ref"):
        _require(left["run"][name] != run[name], "DUPLICATE_RUN")
    gaps = {arm: s["gaps"] for arm, s in (("baseline", left), ("candidate", right)) if s["gaps"]}
    differences = {}
    if not gaps:
        for key, row in left["actual"].items():
            other = right["actual"][key]
            if other["observed"] != row["observed"]:
                differences[key] = dict(baseline=row, candidate=other,
                                        disputed=key in benchmark["disputed"])
    return _report(ctx, "comparison", "not_comparable" if gaps else "comparable",
                   benchmark=benchmark, baseline=left, candidate=right, differences=differences,
                   gaps=gaps, correct_delta=None if gaps else right["correct"] - left["correct"])


def _holdout(plan, validation):
    window = plan["holdout"]
    start, end = _time(window["start"]), _time(window["end"])
    _require(validation["sample_id"] == window["sample_id"]
             and end <= _time(validation["started_at"]), "HOLDOUT_BINDING")
    gaps = []
    if _time(window["reserved_at"]) >= start:
        gaps.append("post_hoc_split")
    if validation["failure"] is not None:
        _text(validation["failure"])
        _require(all(validation[k] is None for k in
                     ("calculation", "selection_bps", "net_bps", "risk_bps", "fee_cents")),
                 "FAILED_VALIDATION_WITH_RESULTS")
        gaps.append("failed_validation")
    if validation["log_complete"] is not True or not validation["access_log_ref"]:
        gaps.append("unverified_access_history")
    else:
        _require(_text(validation["access_log_ref"]) != validation["source_ref"], "SELF_ATTESTED_LOG")
    _require(validation["pilot_status"] in ("unused", "used", "unknown", "not_applicable"),
             "PILOT_STATUS")
    if start < _time("2024-05-01T00:00:00Z") and end > _time("2024-04-01T00:00:00Z"):
        if validation["pilot_status"] != "unused" or not validation["pilot_review_ref"]:
            gaps.append("april_2024_pilot_unresolved")
        else:
            _require(_text(validation["pilot_review_ref"]) != validation["source_ref"],
                     "SELF_ATTESTED_PILOT")
    seen = set()
    _require(type(validation["prior_uses"]) is list, "USE_HISTORY_REQUIRED")
    for use in validation["prior_uses"]:
        _fields(use, "trial_id sample_id start label_end purpose source_ref failure at", exact=True)
        _texts(use, "trial_id sample_id source_ref")
        _require(use["purpose"] in ("development", "tuning", "comparison", "test"), "USAGE")
        _require(use["trial_id"] not in seen, "DUPLICATE_TRIAL")
        seen.add(use["trial_id"])
        if use["failure"] is not None:
            _text(use["failure"])
        first, last = _time(use["start"]), _time(use["label_end"])
        _require(first <= last <= _time(use["at"]) <= _time(validation["published_at"]), "USE_TIME")
        if use["sample_id"] == window["sample_id"] or (first < end and last >= start):
            gaps.append("prior_use:" + use["trial_id"])
    return gaps


def assess_challenger(ctx, comparison, validation, *, trusted):
    """Read an independently pinned paired holdout review, after comparison.

    prior_uses includes failed attempts and any later reuse through the review.
    selection_bps and net_bps are paired increments vs the frozen baseline.
    Never authorizes adoption, even when all predeclared checks pass.
    """
    _read(ctx, comparison, "comparison")
    _pin(trusted, "comparison", comparison)
    _pin(trusted, "validation", validation)
    _fields(validation, "comparison_digest sample_id started_at run_id source_ref reviewer "
            "evidence_type failure log_complete access_log_ref pilot_review_ref pilot_status "
            "prior_uses calculation selection_bps "
            "net_bps risk_bps fee_cents counterevidence " + _CLOCK, exact=True)
    _texts(validation, "run_id source_ref reviewer")
    _require(validation["evidence_type"] in ("fixture", "real"), "EVIDENCE_TYPE")
    _clock(validation, _time(ctx["as_of"]))
    _require(validation["comparison_digest"] == comparison["sha256"]
             and _time(comparison["as_of"]) < _time(validation["started_at"])
             <= _time(validation["published_at"]), "VALIDATION_BINDING")
    bench = comparison["benchmark"]
    plan = bench["plan"]
    for arm in ("baseline", "candidate"):
        run = comparison[arm]["run"]
        _require(validation["reviewer"] != run["method"]["producer"]
                 and all(validation[k] != run[k] for k in ("run_id", "source_ref")),
                 "INDEPENDENT_REVIEW_REQUIRED")
    _unique(validation["counterevidence"], empty=True)
    _require(type(validation["log_complete"]) is bool, "INVALID_ACCESS_HISTORY")
    gaps = _holdout(plan, validation)
    if comparison["status"] != "comparable":
        gaps.append("not_comparable")
    limits = plan["criteria"]
    checks = {}
    if validation["failure"] is None:
        _require(type(validation["calculation"]) is bool, "CALCULATION_EVIDENCE")
        for k in ("selection_bps", "net_bps"):
            _require(type(validation[k]) is int, "EXPECTED_SIGNED_BPS")
        _units(validation["risk_bps"])
        _units(validation["fee_cents"])
    if not gaps:
        checks = dict(calculation=validation["calculation"] and
                      comparison["candidate"]["correct"] >= limits["min_correct"],
                      selection=validation["selection_bps"] >= max(1, limits["min_selection_bps"]),
                      net=validation["net_bps"] >= max(1, limits["min_net_bps"]),
                      risk=validation["risk_bps"] <= limits["max_risk_bps"],
                      cost=validation["fee_cents"] <= limits["max_fee_cents"])
    failed = [key for key, ok in checks.items() if not ok]
    status = "continue_testing" if gaps else "reject" if failed else "retain_for_review"
    result = dict(candidate=bench["candidate"], plan=plan, comparison_digest=comparison["sha256"],
                  validation=validation, checks=checks, failed=failed, gaps=gaps, recommendation=status)
    data = dict(experiment_id=plan["experiment_id"], hypothesis=plan["hypothesis"],
                result_digest=digest(result))
    return _report(ctx, "challenge", status, result=result, data=data, effect="none")
